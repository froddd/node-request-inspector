# Node Request Inspector

This script connects to a local debugger and renders a console and web UIs showing all the external requests made to render a given page, as well as the full context passed to the template.

Quick-and-dirty, fully vibe-coded. Use at your own risk.

## Usage

Get an Express app exposing a debugger running, then run the request interceptor from this repository:

```shell
$ node inspector.mjs
```

This will open an inspector in your console, and also a Web UI available at http://127.0.0.1:9300.
