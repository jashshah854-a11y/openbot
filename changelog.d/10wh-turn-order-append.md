### Fixed

- In a long agent turn, each new message made OpenBot read all earlier messages of that turn again to
  put them in order. The app became slower as the turn grew. Now most new messages are put in order
  without that work.
