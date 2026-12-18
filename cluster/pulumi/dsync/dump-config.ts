// Copyright © Splice contributors
import {
  initDumpConfig,
  SecretsFixtureMap,
  svRunbookAuth0Config,
} from '../common/src/dump-config-common';

async function main() {
  await initDumpConfig();
  //TODO(splice#7780): expected
}

main().catch(e => {
  console.error(e.stack ?? e.message ?? e);
  process.exit(1);
});
