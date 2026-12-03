# @tokn-ai/requests

Embedded TypeScript SDK for routing LLM requests through the providers,
profiles, configuration, and credentials managed by tokn.

The package is an ESM package for Node.js 22+ and Bun. Its public API is
TypeScript, while routing and provider execution run in-process through the
same Rust engine as `tokn-gateway`.

Install it with npm or Bun:

```sh
npm install @tokn-ai/requests
# or
bun add @tokn-ai/requests
```

The package installs a prebuilt native addon through an exact-version optional
dependency. Supported native platforms are macOS arm64 (addon deployment target
11.0), Linux x64 with glibc 2.28+, and Windows x64 MSVC. The selected Node.js or
Bun runtime's own OS requirements also apply. Keep optional dependencies enabled. Other
architectures and musl-based Linux distributions currently require a source
build. Consumer installation does not compile Rust or run an install script.

## Configuration

The SDK accepts v2 `config.toml` documents with `schema_version = 2` and
legacy documents with no schema marker. Legacy input includes sorted `config.d`
fragments and is projected into v2 in memory before using the shared request
runtime. The Rust client owns each configuration/state snapshot and creates
request sessions; its standard adapters supply HTTP, timing, and events.
Successful reloads publish a new snapshot while active requests and streams
retain their original state. Unsupported conversions, malformed input, and
missing config files raise `ConfigurationError`; loading does not migrate or
rewrite source files.

For native v2, set endpoint URLs in `[providers.<id>].base_url`; accounts in
`auth.yaml` and `auth.d` supply credentials without overriding that destination.
For legacy input, account-level destinations are promoted to provider settings,
and accounts in the auth store take precedence over inline accounts with the
same ID. Projection uses v2 routing semantics. See the
[Rust SDK guide](../../docs/sdk.md) for configuration and conversion details.

Pass `config_path`, `auth_path`, or `profile` to `Client.create()` to override
its default sources or profile. Request options can select a different
configured profile for an individual request.

## Usage

```ts
import { Client } from "@tokn-ai/requests";

const client = await Client.create();

try {
  const response = await client
    .generate("smart")
    .system("You are a TypeScript expert.")
    .prompt("Explain this function.")
    .temperature(0.2)
    .send();

  console.log(response.text);
} finally {
  await client.close();
}
```

Requests can also be plain, owned objects that are easy to serialize, queue,
or transform:

```ts
const request = {
  model: "smart",
  prompt: "Plan this migration.",
  top_p: 0.9,
  max_output_tokens: 2048,
  reasoning: {
    effort: "high",
    summary: "auto",
  },
} as const;

const response = await client.send(request);
```

Builder methods use camelCase. Fields that cross the serialization boundary
use snake_case.

## Text and media

Message and tool-result content accepts a string or an ordered array of typed
text, image, audio, video, document, and transcript parts. The same content
types appear in `response.content` and can be reused for display or later input.

```ts
import type { ImageContent } from "@tokn-ai/requests";

const image: ImageContent = {
  type: "image",
  resource: {
    source: { type: "remote", url: "https://example.invalid/chart.png" },
    media_type: "image/png",
  },
};
const response = await client.generate("vision")
  .user([{ type: "text", text: "Explain this chart." }, image])
  .send();
```

Inline resources store standard base64 in `source.data`. Application asset
references require explicit resolution; provider references retain their
account/backend scope. Endpoint and model capabilities determine which media
representations can be sent. Unsupported conversions return an error.
Use `audioOutput({ voice, format })` to request speech and
`imageGeneration({ output_format: "png" })` for the Responses image-generation
tool. Streaming exposes `audio_delta`, `image_preview`, and
`content_completed` events in addition to text and tools. Previews and chunks
are provisional until the generation completes.

## Streaming and cancellation

Generation streams are pull-based async iterables:

```ts
const controller = new AbortController();
const stream = await client.textStream(
  {
    model: "smart",
    prompt: "Write a short explanation.",
  },
  { signal: controller.signal },
);

try {
  for await (const text of stream) {
    process.stdout.write(text);
  }
} finally {
  await stream.close();
}
```

Breaking from a `for await` loop closes the stream automatically. Passing an
`AbortSignal` cancels the underlying Rust operation, including an idle stream
read.

## Raw endpoints

The provider-neutral API is the default. Raw endpoint namespaces remain
available when an application needs an exact wire shape:

```ts
const response = await client.chat.completions.create(
  {
    model: "smart",
    messages: [{ role: "user", content: "Hello" }],
  },
  {
    profile: "work",
    request_id: crypto.randomUUID(),
  },
);
```

## Development

From this directory:

```sh
pnpm install --frozen-lockfile
pnpm build
pnpm test
```

`pnpm build` compiles both the host N-API addon and the TypeScript façade.
An application can then depend on this directory with a local `link:` or
workspace dependency.

For a host-only packaging rehearsal, use Node.js 24 for the release scripts:

```sh
pnpm build
pnpm release:pack --target darwin-arm64
pnpm release:test darwin-arm64
```

Use `linux-x64-gnu` or `win32-x64-msvc` for the other supported hosts. The
install test serves the packed archives from a temporary local npm registry,
installs the facade with npm and Bun into fresh directories, and completes a
native provider request. This verifies dependency selection and loading without
falling back to a checkout binary.

## Registry releases

Run `.github/workflows/release-npm.yml` manually on the intended source ref
with `publish` false for a build rehearsal. The workflow uses `VERSION` when
the optional `version` input is empty. It builds every native target, checks
the Linux artifact's glibc symbol
requirements against the 2.28 floor, packs one facade and three native packages,
and install-tests the same archives with Node.js 22/24 and Bun 1.3.13. Linux
builds and runs native tests inside a digest-pinned PyPA manylinux_2_28 image
with glibc 2.28 and GCC 14. A C11 atomics probe checks the compiler before the
build, and the artifact's glibc symbol gate enforces the published support floor.

Manual publication requires npm write access to the `@tokn-ai` organization.
Publish the three native archives before the facade, using the `npm-packages`
artifact from a successful workflow run and an authenticated npm account. See
the [SDK release guide](../../docs/sdk-release.md) for publication commands
and recovery steps.

npm trusted publishing requires each package to already exist. Register a GitHub
trusted publisher for **each** of `@tokn-ai/requests`,
`@tokn-ai/requests-darwin-arm64`, `@tokn-ai/requests-linux-x64-gnu`, and
`@tokn-ai/requests-win32-x64-msvc`, with repository `tokn-ai/tokn-gateway`, workflow filename
`release-npm.yml`, environment `npm`, and direct `npm publish` allowed. Configure
the `npm` GitHub environment's release protections. Set `publish` true with an
explicit version matching `VERSION` only after review; publication runs only
after every install test passes and release notes are present.

The workflow uses Node.js 24 and checks npm 11.5.1+ for OIDC authentication.
It publishes the verified archives with provenance and disabled lifecycle
scripts, uploading native packages first. A partial-publication retry accepts
an existing version only when the registry archive's integrity matches exactly.
Different bytes require a new version because npm versions are immutable.

References: [NAPI-RS release model](https://napi.rs/docs/deep-dive/release),
[PyPA manylinux build image](https://github.com/pypa/manylinux#manylinux_2_28-almalinux-8-based),
[npm trusted publishing](https://docs.npmjs.com/trusted-publishers/), and
[npm trust prerequisites](https://docs.npmjs.com/cli/v11/commands/npm-trust/).
