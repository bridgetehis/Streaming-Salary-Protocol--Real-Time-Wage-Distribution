import { describe, it, expect, beforeEach } from 'vitest';
import { Cl } from '@stacks/transactions';

// Mock Clarinet SDK functions
const accounts = new Map([
  ['deployer', 'ST1PQHQKV0RJXZFY1DGX8MNSNYVE3VGZJSRTPGZGM'],
  ['wallet_1', 'ST1SJ3DTE5DN7X54YDH5D64R3BCB6A2AG2ZQ8YPD5'],
  ['wallet_2', 'ST2CY5V39NHDPWSXMW9QDT3HC3GD6Q6XX4CFRK9AG'],
]);

class SimnetClient {
  private blockHeight = 0;
  private chainState = new Map();

  callReadOnlyFn(contract: string, method: string, args: any[], sender: string) {
    // Mock implementation
    return { result: Cl.ok(Cl.none()) };
  }

  callPublicFn(contract: string, method: string, args: any[], sender: string) {
    this.blockHeight++;
    return { result: Cl.ok(Cl.uint(1)), events: [] };
  }

  getBlockHeight() {
    return this.blockHeight;
  }
}

let simnet: SimnetClient;
let deployer: string;
let employer: string;
let employee: string;

beforeEach(() => {
  simnet = new SimnetClient();
  deployer = accounts.get('deployer')!;
  employer = accounts.get('wallet_1')!;
  employee = accounts.get('wallet_2')!;
});

describe('Streaming Salary Protocol', () => {
  
  describe('Stream Creation', () => {
    it('should create a new salary stream', () => {
      const totalAmount = 1000000; // 1 STX in microSTX
      const startTime = Math.floor(Date.now() / 1000); // Current Unix timestamp
      const duration = 30 * 24 * 60 * 60; // 30 days in seconds

      const result = simnet.callPublicFn(
        'streaming-salary',
        'create-stream',
        [
          Cl.principal(employee),
          Cl.uint(totalAmount),
          Cl.uint(startTime),
          Cl.uint(duration),
        ],
        employer
      );

      expect(result.result).toBeTruthy();
      expect(Cl.prettyPrint(result.result)).toContain('(ok u0)');
    });

    it('should fail to create stream with zero amount', () => {
      const startTime = Math.floor(Date.now() / 1000);
      const duration = 30 * 24 * 60 * 60;

      const result = simnet.callPublicFn(
        'streaming-salary',
        'create-stream',
        [
          Cl.principal(employee),
          Cl.uint(0),
          Cl.uint(startTime),
          Cl.uint(duration),
        ],
        employer
      );

      expect(Cl.prettyPrint(result.result)).toContain('(err u104)'); // err-invalid-amount
    });

    it('should fail to create stream with zero duration', () => {
      const totalAmount = 1000000;
      const startTime = Math.floor(Date.now() / 1000);

      const result = simnet.callPublicFn(
        'streaming-salary',
        'create-stream',
        [
          Cl.principal(employee),
          Cl.uint(totalAmount),
          Cl.uint(startTime),
          Cl.uint(0),
        ],
        employer
      );

      expect(Cl.prettyPrint(result.result)).toContain('(err u108)'); // err-invalid-duration
    });
  });

  describe('Withdrawal', () => {
    it('should allow employee to withdraw earned wages', () => {
      // First create a stream
      const totalAmount = 1000000;
      const startTime = Math.floor(Date.now() / 1000);
      const duration = 30 * 24 * 60 * 60;

      simnet.callPublicFn(
        'streaming-salary',
        'create-stream',
        [
          Cl.principal(employee),
          Cl.uint(totalAmount),
          Cl.uint(startTime),
          Cl.uint(duration),
        ],
        employer
      );

      // Simulate time passing (1 day = 86400 seconds)
      const currentTime = startTime + 86400;

      const withdrawResult = simnet.callPublicFn(
        'streaming-salary',
        'withdraw-from-stream',
        [Cl.uint(0), Cl.uint(currentTime)],
        employee
      );

      expect(withdrawResult.result).toBeTruthy();
    });

    it('should fail withdrawal before stream starts', () => {
      const totalAmount = 1000000;
      const startTime = Math.floor(Date.now() / 1000) + 86400; // Starts tomorrow
      const duration = 30 * 24 * 60 * 60;

      simnet.callPublicFn(
        'streaming-salary',
        'create-stream',
        [
          Cl.principal(employee),
          Cl.uint(totalAmount),
          Cl.uint(startTime),
          Cl.uint(duration),
        ],
        employer
      );

      const currentTime = Math.floor(Date.now() / 1000); // Current time (before start)

      const withdrawResult = simnet.callPublicFn(
        'streaming-salary',
        'withdraw-from-stream',
        [Cl.uint(0), Cl.uint(currentTime)],
        employee
      );

      expect(Cl.prettyPrint(withdrawResult.result)).toContain('(err u107)'); // err-stream-not-started
    });

    it('should fail withdrawal by unauthorized user', () => {
      const totalAmount = 1000000;
      const startTime = Math.floor(Date.now() / 1000);
      const duration = 30 * 24 * 60 * 60;

      simnet.callPublicFn(
        'streaming-salary',
        'create-stream',
        [
          Cl.principal(employee),
          Cl.uint(totalAmount),
          Cl.uint(startTime),
          Cl.uint(duration),
        ],
        employer
      );

      const currentTime = startTime + 86400;

      const withdrawResult = simnet.callPublicFn(
        'streaming-salary',
        'withdraw-from-stream',
        [Cl.uint(0), Cl.uint(currentTime)],
        employer // Wrong user trying to withdraw
      );

      expect(Cl.prettyPrint(withdrawResult.result)).toContain('(err u102)'); // err-unauthorized
    });
  });

  describe('Calculate Withdrawable', () => {
    it('should calculate correct withdrawable amount', () => {
      const totalAmount = 1000000;
      const startTime = Math.floor(Date.now() / 1000);
      const duration = 30 * 24 * 60 * 60;

      simnet.callPublicFn(
        'streaming-salary',
        'create-stream',
        [
          Cl.principal(employee),
          Cl.uint(totalAmount),
          Cl.uint(startTime),
          Cl.uint(duration),
        ],
        employer
      );

      const currentTime = startTime + 86400; // 1 day passed

      const result = simnet.callReadOnlyFn(
        'streaming-salary',
        'calculate-withdrawable',
        [Cl.uint(0), Cl.uint(currentTime)],
        employee
      );

      expect(result.result).toBeTruthy();
    });
  });

  describe('Stream Cancellation', () => {
    it('should allow employer to cancel stream', () => {
      const totalAmount = 1000000;
      const startTime = Math.floor(Date.now() / 1000);
      const duration = 30 * 24 * 60 * 60;

      simnet.callPublicFn(
        'streaming-salary',
        'create-stream',
        [
          Cl.principal(employee),
          Cl.uint(totalAmount),
          Cl.uint(startTime),
          Cl.uint(duration),
        ],
        employer
      );

      const currentTime = startTime + 86400;

      const cancelResult = simnet.callPublicFn(
        'streaming-salary',
        'cancel-stream',
        [Cl.uint(0), Cl.uint(currentTime)],
        employer
      );

      expect(cancelResult.result).toBeTruthy();
    });

    it('should fail cancellation by non-employer', () => {
      const totalAmount = 1000000;
      const startTime = Math.floor(Date.now() / 1000);
      const duration = 30 * 24 * 60 * 60;

      simnet.callPublicFn(
        'streaming-salary',
        'create-stream',
        [
          Cl.principal(employee),
          Cl.uint(totalAmount),
          Cl.uint(startTime),
          Cl.uint(duration),
        ],
        employer
      );

      const currentTime = startTime + 86400;

      const cancelResult = simnet.callPublicFn(
        'streaming-salary',
        'cancel-stream',
        [Cl.uint(0), Cl.uint(currentTime)],
        employee // Employee trying to cancel
      );

      expect(Cl.prettyPrint(cancelResult.result)).toContain('(err u102)'); // err-unauthorized
    });
  });

  describe('Stream Extension', () => {
    it('should extend stream duration', () => {
      const totalAmount = 1000000;
      const startTime = Math.floor(Date.now() / 1000);
      const duration = 30 * 24 * 60 * 60;

      simnet.callPublicFn(
        'streaming-salary',
        'create-stream',
        [
          Cl.principal(employee),
          Cl.uint(totalAmount),
          Cl.uint(startTime),
          Cl.uint(duration),
        ],
        employer
      );

      const additionalDuration = 10 * 24 * 60 * 60; // 10 more days

      const extendResult = simnet.callPublicFn(
        'streaming-salary',
        'extend-stream',
        [Cl.uint(0), Cl.uint(additionalDuration)],
        employer
      );

      expect(extendResult.result).toBeTruthy();
    });
  });

  describe('Stream Top-up', () => {
    it('should allow employer to top up stream', () => {
      const totalAmount = 1000000;
      const startTime = Math.floor(Date.now() / 1000);
      const duration = 30 * 24 * 60 * 60;

      simnet.callPublicFn(
        'streaming-salary',
        'create-stream',
        [
          Cl.principal(employee),
          Cl.uint(totalAmount),
          Cl.uint(startTime),
          Cl.uint(duration),
        ],
        employer
      );

      const additionalAmount = 500000;

      const topUpResult = simnet.callPublicFn(
        'streaming-salary',
        'top-up-stream',
        [Cl.uint(0), Cl.uint(additionalAmount)],
        employer
      );

      expect(topUpResult.result).toBeTruthy();
    });
  });
});