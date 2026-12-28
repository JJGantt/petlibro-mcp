# Open work

- **A Pi that is up but cannot reach the feeder fails the command** instead of leaving it for the Mac, which
  may reach it. Handing it over is safe only for `NotSent` (nothing left the machine): release the claim and
  let the fallback take it. The timing is what makes it more than a release: `NotSent` can take over a minute to
  come (three reads, a network scan, three more), and the hub and the data MCP stop waiting at 75s, so the Mac's
  feed would land after the caller was told it failed, inviting a second one. `NotSent` has to come sooner first.

- A scheduled feed missed while the Pi is down and the Mac is asleep or away is reported when a collector next
  runs, and only if it was the latest slot by then: the feeder keeps no older feed to judge the others by.
- When the Pi dies in the middle of a feed, the Mac takes the next command only once that feed's claim is `BUSY_S` +
  `BUSY_GRACE_S` old (75s), about when the caller stops waiting. The caller is told it may still dispense, and it does.
  Taking it sooner needs proof the Pi has died, such as its `worker_presence` beat, rather than time alone.
