// SPDX-FileCopyrightText: 2025 Contributors to the CitrineOS Project
//
// SPDX-License-Identifier: Apache-2.0

import type { BootstrapConfig } from '@citrineos/base';
import { Sequelize } from 'sequelize-typescript';
import type { ILogObj } from 'tslog';
import { Logger } from 'tslog';
import {
  type AuthorizationQuerystring,
  type IAuthorizationRepository,
} from '../../../interfaces/index.js';
import { Authorization } from '../model/index.js';
import { SequelizeRepository } from './Base.js';

export class SequelizeAuthorizationRepository
  extends SequelizeRepository<Authorization>
  implements IAuthorizationRepository
{
  constructor(config: BootstrapConfig, logger?: Logger<ILogObj>, sequelizeInstance?: Sequelize) {
    super(config, Authorization.MODEL_NAME, logger, sequelizeInstance);
  }

  async readAllByQuerystring(
    tenantId: number,
    query: AuthorizationQuerystring,
  ): Promise<Authorization[]> {
    return await super.readAllByQuery(tenantId, this._constructQuery(tenantId, query));
  }

  async readOnlyOneByQuerystring(
    tenantId: number,
    query: AuthorizationQuerystring,
  ): Promise<Authorization | undefined> {
    return await super.readOnlyOneByQuery(tenantId, this._constructQuery(tenantId, query));
  }

  /**
   * Private Methods
   */

  private _constructQuery(tenantId: number, queryParams: AuthorizationQuerystring): object {
    // Ohne den Kunden in der Bedingung gilt eine Kennung bei allen Kunden, nicht nur bei dem, dem sie gehört (#404).
    // Die Kennung steht immer in der Bedingung, auch wenn sie leer ist: Sonst passt eine leere Kennung auf jede
    // Zeile des Kunden, und bei einem Kunden mit nur einem Eintrag gälte sie als dessen Karte.
    const where: any = { tenantId, idToken: queryParams.idToken ?? '' };
    // 1.6 doesn't have the concept of token type. But we need to support token type for 2.0.1 messages.
    if (queryParams.type) {
      where.idTokenType = queryParams.type;
    }

    return {
      where,
    };
  }
}
