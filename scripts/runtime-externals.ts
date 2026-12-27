/**
 * Optional peers of StitchKit for surfaces this project does not use. Every build of the runtime leaves
 * them out, so none carries React or the MCP SDK for code that is never reached.
 */
export const RUNTIME_EXTERNALS = [
  '@tanstack/react-query',
  'react-query-kit',
  'react',
  'ai',
  '@modelcontextprotocol/server',
  '@modelcontextprotocol/ext-apps',
  'srvx',
];
