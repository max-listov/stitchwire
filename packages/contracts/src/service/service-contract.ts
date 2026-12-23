import { defineContract } from '../define-contract.ts';
import { LocalServiceWireResultSchema, ServiceCallSchema } from './contracts.ts';
import { SERVICE_MAX_REQUEST_ENVELOPE_BYTES } from './request-bounds.ts';

export const serviceContract = defineContract(
  { prefix: 'wire', scope: 'public' },
  {
    invokeService: {
      method: 'POST',
      path: '/services/invoke',
      desc: 'Invoke an explicitly granted owner operation',
      input: ServiceCallSchema,
      // Owner executor and broker outer-node gate already verified response JSON; the SDK reader
      // also parses JSON, so the local door checks shape and UTF-8 bounds without a redundant parse.
      output: LocalServiceWireResultSchema,
      maxJsonBodyBytes: SERVICE_MAX_REQUEST_ENVELOPE_BYTES,
    },
  },
);
