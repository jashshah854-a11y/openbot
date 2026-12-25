### Fixed

- Routine and workflow runs of a Claude agent no longer wait 30 seconds each time for an app (MCP server)
  that cannot connect, for example because its API key is not valid. After an app did not connect for the
  full 30 seconds in two runs in a row, the next run waits about 2 seconds for it, and OpenBot continues to
  connect it while the run works. When the app connects again, when you change its settings, or when that run
  ends too early to know, the next run waits for it as before.
