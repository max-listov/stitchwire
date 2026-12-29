# A phone on a broker of its own

`bun run example:device` starts a separate broker on port 8799, with a certificate it makes for itself,
and one machine, `desk`. It prints a QR code that lets one phone on the same network in. No installed
fleet state is read or changed, and everything is gone when it stops.

Without arguments the machine serves `example.clock`: `now` answers once, `ticks` every second. Name
[declaration files](../../docs/architecture/service-declarations.md) to serve real owners instead:

```sh
bun run example:device ./owner.window.json
```

A service answers a phone only where its declaration has `devices`
([devices](../../docs/architecture/devices.md)). The text under the code is the same link, for a
simulator, which has no camera. The client for the phone is in [`swift/`](../../swift/README.md);
`test/swift-client.test.ts` runs it against this example.
