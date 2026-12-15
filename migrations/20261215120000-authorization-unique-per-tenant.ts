// SPDX-FileCopyrightText: 2025 Contributors to the CitrineOS Project
//
// SPDX-License-Identifier: Apache-2.0
'use strict';

/** @type {import('sequelize-cli').Migration} */
import { QueryInterface } from 'sequelize';

/**
 * Eine Kennung gehört zu einem Kunden (#404).
 *
 * Bisher war `(idToken, idTokenType)` global eindeutig und die Prüfung beim Autorisieren
 * ignorierte den Kunden: Eine Karte, die bei Kunde A eingetragen war, lud an den Säulen
 * aller anderen Kunden. Beides zusammen wird geändert: Die Eindeutigkeit bekommt den Kunden
 * (`tenantId`), und `SequelizeAuthorizationRepository` filtert danach. Die beiden Teile
 * dürfen nicht getrennt ausgerollt werden.
 *
 * Ein Token, den die Säule selbst schickt, hat bei allen Kunden denselben Wert und existierte
 * wegen der globalen Eindeutigkeit nur einmal. Dass er überall funktionierte, lag allein am
 * Fehler. Damit das Verhalten gleich bleibt, bekommt jeder Kunde in dieser Migration seine
 * Kopie, sonst blieben die betroffenen Säulen bei allen Kunden außer einem stehen.
 */
const SHARED_TOKENS = [
  // Herstellerlokaler Token der Mennekes-Säulen bei ausgeschalteter Kostenlos-Ladung.
  'freecharging',
  // Vorgabewert der KEBA-Säulen bei ausgeschalteter Autorisierung; bei allen Kunden gleich.
  'predefinedTokenId',
  // Von uns von Hand angelegt, nicht im Code; auf Prod einmal vorhanden. Bleibt bei allen Kunden gültig wie bisher.
  'ampwayTokenId',
];

// Wartet die Migration hinter einer langen Transaktion, soll sie abbrechen statt alle Authorize-Abfragen aufzustauen.
// Schlägt sie so fehl, bleibt die Datenbank unverändert, und der Deploy lässt sich wiederholen.
const LOCK_TIMEOUT = '5s';

const OLD_INDEX = 'idToken_type';
const NEW_INDEX = 'Authorizations_tenantId_idToken_idTokenType_key';

export default {
  up: async (queryInterface: QueryInterface) => {
    await queryInterface.sequelize.transaction(async (transaction) => {
      await queryInterface.sequelize.query(`SET LOCAL lock_timeout = '${LOCK_TIMEOUT}';`, {
        transaction,
      });
      await queryInterface.sequelize.query(`DROP INDEX IF EXISTS "${OLD_INDEX}";`, { transaction });
      await queryInterface.sequelize.query(
        `CREATE UNIQUE INDEX IF NOT EXISTS "${NEW_INDEX}"
           ON "Authorizations" ("tenantId", "idToken", "idTokenType");`,
        { transaction },
      );

      // Spalten der Kopie: alles außer Schlüssel, Kunde und den Verweisen, die zu einem anderen Kunden gehören.
      const [columns] = (await queryInterface.sequelize.query(
        `SELECT column_name FROM information_schema.columns
          WHERE table_name = 'Authorizations'
            AND table_schema = current_schema()
            AND column_name NOT IN ('id', 'tenantId', 'groupAuthorizationId', 'tenantPartnerId')`,
        { transaction },
      )) as [{ column_name: string }[], unknown];
      const columnList = columns.map((c) => `"${c.column_name}"`).join(', ');
      const selectList = columns.map((c) => `source."${c.column_name}"`).join(', ');

      for (const token of SHARED_TOKENS) {
        // Je Kunde, bei dem es den Token noch nicht gibt. Wer ihn schon hat, behält seinen Eintrag.
        await queryInterface.sequelize.query(
          `INSERT INTO "Authorizations" ("tenantId", ${columnList})
           SELECT tenant."id", ${selectList}
             FROM "Tenants" tenant
             CROSS JOIN LATERAL (
               SELECT * FROM "Authorizations"
                WHERE "idToken" = :token
                ORDER BY "id"
                LIMIT 1
             ) source
            WHERE NOT EXISTS (
              SELECT 1 FROM "Authorizations" existing
               WHERE existing."tenantId" = tenant."id"
                 AND existing."idToken" = :token
                 AND existing."idTokenType" IS NOT DISTINCT FROM source."idTokenType"
            );`,
          { transaction, replacements: { token } },
        );
      }
    });
  },

  down: async (queryInterface: QueryInterface) => {
    await queryInterface.sequelize.transaction(async (transaction) => {
      await queryInterface.sequelize.query(`SET LOCAL lock_timeout = '${LOCK_TIMEOUT}';`, {
        transaction,
      });

      // Zurück zur globalen Eindeutigkeit: Gleiche Kennungen bei mehreren Kunden müssen weg, der älteste Eintrag bleibt.
      // Achtung: Das löscht auch Karten, die bewusst bei zwei Kunden eingetragen wurden.
      //
      // Vorher wird alles, was auf eine zu löschende Kopie zeigt (Ladevorgänge, lokale Liste, Gruppen), auf den
      // behaltenen Eintrag umgesetzt. Sonst verlören Ladevorgänge ihre Karte (`ON DELETE SET NULL`), und die lokale
      // Liste ließe das Löschen gar nicht zu (kein `ON DELETE`). Die Fremdschlüssel kommen aus dem Katalog, damit
      // keine später hinzugekommene Tabelle vergessen wird.
      const [references] = (await queryInterface.sequelize.query(
        `SELECT c.conrelid::regclass::text AS table_name, a.attname AS column_name
           FROM pg_constraint c
           JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = c.conkey[1]
          WHERE c.contype = 'f'
            AND c.confrelid = '"Authorizations"'::regclass
            AND array_length(c.conkey, 1) = 1`,
        { transaction },
      )) as [{ table_name: string; column_name: string }[], unknown];
      for (const reference of references) {
        await queryInterface.sequelize.query(
          `UPDATE ${reference.table_name} AS referrer
              SET "${reference.column_name}" = mapping.kept_id
             FROM (
               SELECT duplicate."id" AS duplicate_id,
                      (SELECT MIN(kept."id") FROM "Authorizations" kept
                        WHERE kept."idToken" = duplicate."idToken"
                          AND kept."idTokenType" IS NOT DISTINCT FROM duplicate."idTokenType") AS kept_id
                 FROM "Authorizations" duplicate
             ) mapping
            WHERE referrer."${reference.column_name}" = mapping.duplicate_id
              AND mapping.kept_id < mapping.duplicate_id;`,
          { transaction },
        );
      }
      await queryInterface.sequelize.query(
        `DELETE FROM "Authorizations" duplicate
          USING "Authorizations" kept
          WHERE duplicate."idToken" = kept."idToken"
            AND duplicate."idTokenType" IS NOT DISTINCT FROM kept."idTokenType"
            AND duplicate."id" > kept."id";`,
        { transaction },
      );
      await queryInterface.sequelize.query(`DROP INDEX IF EXISTS "${NEW_INDEX}";`, { transaction });
      await queryInterface.sequelize.query(
        `CREATE UNIQUE INDEX IF NOT EXISTS "${OLD_INDEX}"
           ON "Authorizations" ("idToken", "idTokenType");`,
        { transaction },
      );
    });
  },
};
