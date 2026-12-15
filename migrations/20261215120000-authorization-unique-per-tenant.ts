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
  // Von ampway selbst angelegt und auf Prod einmal vorhanden. Bleibt bei allen Kunden gültig wie bisher.
  'ampwayTokenId',
];

const OLD_INDEX = 'idToken_type';
const NEW_INDEX = 'Authorizations_tenantId_idToken_idTokenType_key';

export default {
  up: async (queryInterface: QueryInterface) => {
    await queryInterface.sequelize.transaction(async (transaction) => {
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
      // Zurück zur globalen Eindeutigkeit: Gleiche Kennungen bei mehreren Kunden müssen weg, der älteste Eintrag bleibt.
      // Achtung: Das löscht auch Karten, die bewusst bei zwei Kunden eingetragen wurden.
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
