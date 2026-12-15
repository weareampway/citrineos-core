// SPDX-FileCopyrightText: 2025 Contributors to the CitrineOS Project
//
// SPDX-License-Identifier: Apache-2.0
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { BootstrapConfig, OCPP2_0_1 } from '@citrineos/base';
import { Sequelize } from 'sequelize-typescript';
import { ILogObj, Logger } from 'tslog';
import { Authorization } from '../../../../src/layers/sequelize/model/Authorization/Authorization';
import { SendLocalList } from '../../../../src/layers/sequelize/model/Authorization/SendLocalList';
import { SequelizeLocalAuthListRepository } from '../../../../src/layers/sequelize/repository/LocalAuthList';

// Mock the util module to avoid circular dependency issues during test loading
vi.mock('../../../../src/layers/sequelize/util', () => ({
  DefaultSequelizeInstance: {
    getInstance: vi.fn(),
  },
}));

describe('SequelizeLocalAuthListRepository', () => {
  let repository: SequelizeLocalAuthListRepository;
  let findOne: ReturnType<typeof vi.spyOn>;

  beforeEach(() => {
    findOne = vi.spyOn(Authorization, 'findOne').mockResolvedValue(null as any);
    vi.spyOn(SendLocalList, 'build').mockReturnValue({ id: 1 } as any);
    const sendLocalList = { create: vi.fn().mockResolvedValue({ id: 1 }) } as any;
    const logger = { getSubLogger: vi.fn().mockReturnThis() } as unknown as Logger<ILogObj>;
    repository = new SequelizeLocalAuthListRepository(
      {} as BootstrapConfig,
      logger,
      { models: {} } as unknown as Sequelize,
      {} as any,
      {} as any,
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
});
