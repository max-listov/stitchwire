import { z } from 'zod';
import { lazySchema } from '../protocol/lazy-schema.ts';
export const LOCAL_API_VERSION = 7;
export const LocalVersionSchema = lazySchema(() => z.literal(LOCAL_API_VERSION));
