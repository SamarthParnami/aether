# The demo classroom

A small live class on top of `@aether/react`: slides, raised hands, mute, presence, pointers and an
admin who can hold the slide or a mute. It shows how to use the hooks.

```bash
corepack enable && yarn install   # once
yarn demo                         # needs Go and Buf; prints a link per role
```

Then do your worst: kill or freeze the server with the commands it prints, close the laptop, reload.
Every tab catches up by itself. (Switching the wifi off does nothing here: it all runs on this
machine. In Chrome, set the tab to Offline in the developer tools instead.)

## Debugging a class

`window.aether` in the browser console has the `room` and a `write(key, value)`
(refused for students). The outermost
element carries `data-status` and `data-seq`: two tabs with the same `data-seq` show the same state.
Add `&ttl=10` to a link for tokens that expire after ten seconds.
