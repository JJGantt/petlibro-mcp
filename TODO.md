# Open work

- **A Pi that is up but cannot reach the feeder fails the command** instead of leaving it for the Mac, which
  may reach it. Handing it over is safe only for `NotSent` (nothing left the machine): release the claim and
  let the fallback take it.
- **Nothing alerts on an empty hopper.** `food_level` (dp 241) is mirrored to `device_status` and no
  notification reads it.
- **No CI workflow**: the tests run by hand.

- A scheduled feed missed while the Pi is down and the Mac is asleep or away is reported by nobody.
