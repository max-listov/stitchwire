import { afterAll } from 'bun:test';
import { removeTemporary } from './temporary.ts';

// Bun runs no `exit` listener of a test process. A hook of a preloaded file runs after its last test.
afterAll(removeTemporary);
