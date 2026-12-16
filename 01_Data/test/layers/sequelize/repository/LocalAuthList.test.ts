// SPDX-FileCopyrightText: 2025 Contributors to the CitrineOS Project
//
// SPDX-License-Identifier: Apache-2.0
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { BootstrapConfig, OCPP2_0_1 } from '@citrineos/base';
import { Sequelize } from 'sequelize-typescript';
import { ILogObj, Logger } from 'tslog';
import { Authorization } from '../../../../src/layers/sequelize/model/Authorization/Authorization';
import { LocalListAuthorization } from '../../../../src/layers/sequelize/model/Authorization/LocalListAuthorization';
import { SendLocalList } from '../../../../src/layers/sequelize/model/Authorization/SendLocalList';
import { SendLocalListAuthorization } from '../../../../src/layers/sequelize/model/Authorization/SendLocalListAuthorization';
import { SequelizeLocalAuthListRepository } from '../../../../src/layers/sequelize/repository/LocalAuthList';

// Mock the util module to avoid circular dependency issues during test loading
vi.mock('../../../../src/layers/sequelize/util', () => ({
  DefaultSequelizeInstance: {
    getInstance: vi.fn(),
  },
}));

/**
 * Baut ein Objekt wie eine Sequelize-Instanz: Die Werte liegen in `dataValues`, die Attribute sind Getter am Prototyp.
 * Ein Spread (`...instance`) sieht deshalb nur `dataValues`, nicht `idToken` & Co.
 */
function sequelizeLikeAuthorization(values: Record<string, unknown>): Authorization {
  const getters: PropertyDescriptorMap = {};
  for (const key of Object.keys(values)) {
    getters[key] = {
      get(this: { dataValues: Record<string, unknown> }) {
        return this.dataValues[key];
      },
    };
  }
  const instance = Object.create(Object.defineProperties({}, getters));
  instance.dataValues = values;
  return instance as Authorization;
}

describe('SequelizeLocalAuthListRepository', () => {
  let repository: SequelizeLocalAuthListRepository;
  let findOne: ReturnType<typeof vi.spyOn>;
  let buildLocalListAuthorization: ReturnType<typeof vi.spyOn>;

  beforeEach(() => {
    findOne = vi.spyOn(Authorization, 'findOne').mockResolvedValue(null as any);
    buildLocalListAuthorization = vi
      .spyOn(LocalListAuthorization, 'build')
      .mockImplementation((values: any) => values);
    vi.spyOn(SendLocalListAuthorization, 'create').mockResolvedValue({} as any);
    vi.spyOn(SendLocalList, 'build').mockReturnValue({ id: 1 } as any);
    const sendLocalList = {
      create: vi.fn().mockResolvedValue({ id: 1, reload: vi.fn() }),
      emit: vi.fn(),
    } as any;
    const localListAuthorization = {
      create: vi.fn().mockImplementation((_tenantId: number, value: any) => ({ id: 31, ...value })),
    } as any;
    const logger = { getSubLogger: vi.fn().mockReturnThis() } as unknown as Logger<ILogObj>;
    repository = new SequelizeLocalAuthListRepository(
      {} as BootstrapConfig,
      logger,
      { models: {} } as unknown as Sequelize,
      {} as any,
      localListAuthorization,
      sendLocalList,
    );
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  // #404: Dieselbe Kennung kann bei mehreren Kunden stehen, die lokale Liste nimmt nur die des eigenen.
  it('looks for the authorization of the tenant that sends the list', async () => {
    await expect(
      repository.createSendLocalListFromRequestData(
        7,
        'station-1',
        'corr-1',
        OCPP2_0_1.UpdateEnumType.Full,
        1,
        [{ idToken: { idToken: 'shared', type: OCPP2_0_1.IdTokenEnumType.Local } }],
      ),
    ).rejects.toThrow('Authorization not found');

    expect(findOne).toHaveBeenCalledWith({
      where: expect.objectContaining({ tenantId: 7, idToken: 'shared' }),
    });
  });

  it('looks for the group token at the tenant that sends the list as well', async () => {
    findOne
      .mockResolvedValueOnce(
        sequelizeLikeAuthorization({ id: 11, idToken: 'card', groupAuthorizationId: 12 }),
      )
      .mockResolvedValueOnce(sequelizeLikeAuthorization({ id: 12, idToken: 'group' }));

    await repository.createSendLocalListFromRequestData(
      7,
      'station-1',
      'corr-1',
      OCPP2_0_1.UpdateEnumType.Full,
      1,
      [
        {
          idToken: { idToken: 'card', type: OCPP2_0_1.IdTokenEnumType.ISO14443 },
          idTokenInfo: {
            status: OCPP2_0_1.AuthorizationStatusEnumType.Accepted,
            groupIdToken: { idToken: 'group', type: OCPP2_0_1.IdTokenEnumType.Central },
          },
        },
      ],
    );

    expect(findOne).toHaveBeenNthCalledWith(2, {
      where: expect.objectContaining({ tenantId: 7, idToken: 'group' }),
    });
  });

  it('copies the token and its fields into the local list entry', async () => {
    findOne.mockResolvedValueOnce(
      sequelizeLikeAuthorization({
        id: 11,
        tenantId: 7,
        idToken: 'card',
        idTokenType: 'ISO14443',
        status: 'Accepted',
        cacheExpiryDateTime: '2027-01-01T00:00:00.000Z',
        groupAuthorizationId: null,
      }),
    );

    await repository.createSendLocalListFromRequestData(
      7,
      'station-1',
      'corr-1',
      OCPP2_0_1.UpdateEnumType.Full,
      1,
      [{ idToken: { idToken: 'card', type: OCPP2_0_1.IdTokenEnumType.ISO14443 } }],
    );

    expect(buildLocalListAuthorization).toHaveBeenCalledWith(
      expect.objectContaining({
        tenantId: 7,
        authorizationId: 11,
        idToken: 'card',
        idTokenType: 'ISO14443',
        status: 'Accepted',
        cacheExpiryDateTime: '2027-01-01T00:00:00.000Z',
      }),
    );
  });
});
