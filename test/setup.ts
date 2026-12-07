// Hermetic test suite: the Glue catalog's default port talks to AWS, so the
// suite runs with registration disabled unless a test injects a fake port.
process.env['SLIMLAKE_CATALOG'] = 'off';
