// SPDX-FileCopyrightText: 2025 Contributors to the CitrineOS Project
//
// SPDX-License-Identifier: Apache-2.0
import { beforeEach, describe, expect, it, Mocked, vi } from 'vitest';
import { BootstrapConfig } from '@citrineos/base';
import { Sequelize } from 'sequelize-typescript';
import { ILogObj, Logger } from 'tslog';
import { Authorization } from '../../../../src/layers/sequelize/model/Authorization/Authorization';
import { SequelizeAuthorizationRepository } from '../../../../src/layers/sequelize/repository/Authorization';

// Mock the util module to avoid circular dependency issues during test loading
vi.mock('../../../../src/layers/sequelize/util', () => ({
  DefaultSequelizeInstance: {
    getInstance: vi.fn(),
  },
}));

describe('SequelizeAuthorizationRepository', () => {
  let repository: SequelizeAuthorizationRepository;
  let findAll: ReturnType<typeof vi.fn>;

  beforeEach(() => {
    findAll = vi.fn().mockResolvedValue([]);
    const mockSequelize = {
      models: { [Authorization.MODEL_NAME]: { findAll } },
    } as unknown as Mocked<Sequelize>;
    const mockLogger = {
      debug: vi.fn(),
      info: vi.fn(),
      warn: vi.fn(),
      error: vi.fn(),
      getSubLogger: vi.fn().mockReturnThis(),
    } as unknown as Mocked<Logger<ILogObj>>;

    repository = new SequelizeAuthorizationRepository(
      {} as BootstrapConfig,
      mockLogger,
      mockSequelize,
    );
  });

  // #404: Eine Karte, die bei Kunde A steht, darf an den Säulen von Kunde B nicht gelten.
  it('only looks for the token at the tenant that asks', async () => {
    await repository.readAllByQuerystring(2, { idToken: 'abc123', type: null });

    expect(findAll).toHaveBeenCalledWith({ where: { tenantId: 2, idToken: 'abc123' } });
  });

  it('keeps the token type in the condition when there is one (OCPP 2.0.1)', async () => {
    await repository.readAllByQuerystring(3, { idToken: 'abc123', type: 'Central' as any });

    expect(findAll).toHaveBeenCalledWith({
      where: { tenantId: 3, idToken: 'abc123', idTokenType: 'Central' },
    });
  });

  it('applies the tenant to the single-result lookup as well', async () => {
    await repository.readOnlyOneByQuerystring(5, { idToken: 'abc123', type: null });

    expect(findAll).toHaveBeenCalledWith(
      expect.objectContaining({ where: expect.objectContaining({ tenantId: 5 }) }),
    );
  });

  it('asks again for each tenant: the same card at two tenants is two separate lookups', async () => {
    await repository.readAllByQuerystring(1, { idToken: 'shared', type: null });
    await repository.readAllByQuerystring(2, { idToken: 'shared', type: null });

    expect(findAll).toHaveBeenNthCalledWith(1, { where: { tenantId: 1, idToken: 'shared' } });
    expect(findAll).toHaveBeenNthCalledWith(2, { where: { tenantId: 2, idToken: 'shared' } });
  });

  // Ein leeres idTag (OCPP 1.6 erlaubt es) darf nicht auf jede Zeile des Kunden passen: Bei einem Kunden mit nur
  // einem Eintrag gälte es sonst als dessen Karte.
  it('keeps an empty token in the condition instead of matching every authorization of the tenant', async () => {
    await repository.readAllByQuerystring(4, { idToken: '', type: null });
    await repository.readOnlyOneByQuerystring(4, { idToken: '', type: null });

    expect(findAll).toHaveBeenNthCalledWith(1, { where: { tenantId: 4, idToken: '' } });
    expect(findAll).toHaveBeenNthCalledWith(2, { where: { tenantId: 4, idToken: '' } });
  });
});
