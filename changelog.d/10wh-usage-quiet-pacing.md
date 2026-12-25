### Changed

- OpenBot starts a stopped provider CLI less often to read its usage. While the usage of a provider that you do not use stays the same, the reads wait longer, up to one hour. When the usage changes, a limit resets, or the provider runs, OpenBot reads the usage every five minutes again. OpenBot also reads the usage when you open the usage card or the provider settings, and before it uses the number to select an account or to start a background review.
