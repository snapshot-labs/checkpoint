import { z } from 'zod';

export const contractEventConfigSchema = z.object({
  name: z.string(),
  fn: z.string()
});

export const contractSourceConfigSchema = z.object({
  contract: z.string(),
  abi: z.string().optional(),
  start: z.number().gte(0),
  events: z.array(contractEventConfigSchema)
});

export const contractTemplateSchema = z.object({
  abi: z.string().optional(),
  events: z.array(contractEventConfigSchema)
});

export const checkpointConfigSchema = z.object({
  network_node_url: z.string().url(),
  optimistic_indexing: z.boolean().optional(),
  fetch_interval: z.number().optional(),
  /**
   * Follow the head with one logs query per fetch interval instead of fetching
   * every block. Meant for networks with fast blocks, where fetching every
   * block costs many requests. EVM only. Ignored when tx_fn, global_events or
   * optimistic_indexing is used.
   *
   * The node must refuse a logs query for a range it does not fully have. A
   * load balancer over nodes on different forks can answer a range from the
   * wrong one: the logs handled at the head are compared with the chain once
   * they are 50 blocks behind it, and the indexer rolls back to the block
   * before the first difference. A process that stops before that does not
   * compare its last blocks.
   *
   * After a reorg the blocks since the previous poll are handled again, after
   * a difference up to 150 blocks: state_retention_blocks must be larger, and
   * writers must not have side effects outside the entities. The checkpoints
   * list is not used.
   */
  range_polling: z.boolean().optional(),
  start: z.number().gte(0).optional(),
  tx_fn: z.string().optional(),
  global_events: z.array(contractEventConfigSchema).optional(),
  sources: z.array(contractSourceConfigSchema).optional(),
  templates: z.record(contractTemplateSchema).optional(),
  abis: z.record(z.any()).optional(),
  state_retention_blocks: z.number().int().positive().optional(),
  max_blocks_per_request: z.number().int().positive().optional()
});

export const overridesConfigSchema = z.object({
  /** Decimal types to define for use in your schema. */
  decimal_types: z
    .record(
      z.object({
        p: z.number(),
        d: z.number()
      })
    )
    .optional()
});
