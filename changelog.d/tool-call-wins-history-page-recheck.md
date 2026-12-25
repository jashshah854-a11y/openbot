### Changed

- Reading a page of chat history checks the returned messages in one database read. This reduces the wait on longer pages.
