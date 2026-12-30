import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { KiroSettings } from "@t3tools/provider-kiro/settings";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { checkKiroProviderStatus, type KiroModelEfforts } from "@t3tools/provider-kiro/testing";

const encoder = new TextEncoder();
const settings = Schema.decodeSync(KiroSettings)({ enabled: true });

interface CliOutput {
  readonly stdout: string;
  readonly code: number;
}

function processHandle(output: CliOutput) {
  return ChildProcessSpawner.makeHandle({
    pid: ChildProcessSpawner.ProcessId(900_000_002),
    exitCode: Effect.succeed(ChildProcessSpawner.ExitCode(output.code)),
    exitStatus: Effect.succeed({
      _tag: "Exited",
      code: ChildProcessSpawner.ExitCode(output.code),
    }),
    isRunning: Effect.succeed(false),
    kill: () => Effect.void,
    unref: Effect.succeed(Effect.void),
    stdin: Sink.drain,
    stdout:
      output.stdout.length === 0 ? Stream.empty : Stream.succeed(encoder.encode(output.stdout)),
    stderr: Stream.empty,
    all: Stream.empty,
    getInputFd: () => Sink.drain,
    getOutputFd: () => Stream.empty,
  });
}

const KIRO_ACP_ARGS = "acp --agent-engine=v3 --auth-method=cli";
const decodeRequest = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.Struct({ id: Schema.Union([Schema.String, Schema.Number]), method: Schema.String }),
  ),
);

/**
 * A `kiro-cli acp` that answers `initialize`, and `_kiro/config/template` and
 * `session/new` when scripted; anything else fails.
 */
const acpProcess = (
  scripted: { readonly template?: unknown; readonly session?: unknown },
  onSession: () => void,
) =>
  Effect.gen(function* () {
    const output = yield* Queue.unbounded<Uint8Array>();
    const exited = yield* Deferred.make<ChildProcessSpawner.ExitCode>();
    const terminate = Deferred.succeed(exited, ChildProcessSpawner.ExitCode(0)).pipe(
      Effect.andThen(Queue.shutdown(output)),
      Effect.asVoid,
    );
    const reply = (line: string) => {
      const request = decodeRequest(line);
      if (request.method === "session/new") onSession();
      const result =
        request.method === "initialize"
          ? { protocolVersion: 1, agentCapabilities: {}, authMethods: [] }
          : request.method === "_kiro/config/template"
            ? scripted.template
            : request.method === "session/new"
              ? scripted.session
              : undefined;
      const response =
        result === undefined
          ? { error: { code: -32601, message: `${request.method} is not scripted` } }
          : { result };
      return Queue.offer(
        output,
        encoder.encode(`${JSON.stringify({ jsonrpc: "2.0", id: request.id, ...response })}\n`),
      );
    };
    return ChildProcessSpawner.makeHandle({
      pid: ChildProcessSpawner.ProcessId(900_000_003),
      exitCode: Deferred.await(exited),
      exitStatus: Effect.map(Deferred.await(exited), (code) => ({ _tag: "Exited", code })),
      isRunning: Deferred.isDone(exited).pipe(Effect.map((done) => !done)),
      kill: () => terminate,
      unref: Effect.succeed(Effect.void),
      stdin: Sink.forEach((bytes: Uint8Array) =>
        Effect.forEach(
          new TextDecoder()
            .decode(bytes)
            .split("\n")
            .filter((line) => line.trim().length > 0),
          reply,
        ),
      ),
      stdout: Stream.fromQueue(output),
      stderr: Stream.empty,
      all: Stream.empty,
      getInputFd: () => Sink.drain,
      getOutputFd: () => Stream.empty,
    });
  });

/** Answers `kiro-cli` invocations by their arguments and records which ran. */
function kiroCli(
  outputs: Record<string, CliOutput>,
  scripted: { readonly template?: unknown; readonly session?: unknown },
) {
  const invoked: Array<string> = [];
  /** `KIRO_HOME` of each process that opened a session. */
  const sessionHomes: Array<string | undefined> = [];
  const spawner = ChildProcessSpawner.make((command) => {
    if (!ChildProcess.isStandardCommand(command)) return Effect.die("unexpected pipeline");
    const args = command.args.join(" ");
    invoked.push(args);
    return args === KIRO_ACP_ARGS &&
      (scripted.template !== undefined || scripted.session !== undefined)
      ? acpProcess(scripted, () => {
          const home = command.options.env?.KIRO_HOME;
          sessionHomes.push(typeof home === "string" ? home : undefined);
        })
      : Effect.succeed(processHandle(outputs[args] ?? { stdout: "", code: 127 }));
  });
  return { invoked, sessionHomes, spawner };
}

const check = (
  outputs: Record<string, CliOutput>,
  options: {
    readonly template?: unknown;
    readonly session?: unknown;
    readonly settings?: KiroSettings;
    readonly efforts?: Ref.Ref<KiroModelEfforts>;
  } = {},
) =>
  Effect.gen(function* () {
    const cli = kiroCli(outputs, options);
    const efforts = options.efforts ?? (yield* Ref.make<KiroModelEfforts>(new Map()));
    const snapshot = yield* checkKiroProviderStatus(options.settings ?? settings, {}, efforts).pipe(
      Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, cli.spawner),
    );
    return { snapshot, invoked: cli.invoked, sessionHomes: cli.sessionHomes };
  }).pipe(Effect.provide(NodeServices.layer));

/** The signed-in CLI outputs for an account listing `models`. */
const signedIn = (models: ReadonlyArray<string>): Record<string, CliOutput> => ({
  "--version": { stdout: "kiro-cli 3.14.0\n", code: 0 },
  "whoami --format json": { stdout: '{"accountType":"SocialGitHub"}\n', code: 0 },
  "chat --list-models --format json": {
    stdout: JSON.stringify({
      models: models.map((model_id) => ({ model_id })),
      default_model: "auto",
    }),
    code: 0,
  },
});

// The `model` option of Kiro CLI 3.14.0's `session/new` result, trimmed.
const effortChoice = (value: string, kiro?: Record<string, unknown>) => ({
  value,
  name: value,
  ...(kiro ? { _meta: { kiro } } : {}),
});
const KIRO_SESSION = {
  sessionId: "sess-probe",
  configOptions: [
    {
      type: "select",
      id: "model",
      name: "Model",
      category: "model",
      currentValue: "auto",
      options: [
        effortChoice("auto", { hasEffort: false }),
        effortChoice("claude-sonnet-5.5", {
          hasEffort: true,
          effortLevels: ["low", "medium"],
          defaultEffortLevel: "low",
        }),
        effortChoice("claude-unreleased", {
          hasEffort: true,
          effortLevels: ["low", "high"],
          defaultEffortLevel: "high",
        }),
        effortChoice("claude-opus-4.6", { hasEffort: false }),
        effortChoice("claude-sonnet-5"),
      ],
    },
  ],
};

/** Each model's reasoning levels and preselected level. */
const effortsBySlug = (snapshot: {
  readonly models: Effect.Success<ReturnType<typeof check>>["snapshot"]["models"];
}) =>
  Object.fromEntries(
    snapshot.models.map((model) => {
      const effort = model.capabilities?.optionDescriptors?.find(
        (descriptor) => descriptor.id === "reasoningEffort",
      );
      return [
        model.slug,
        effort?.type === "select"
          ? [effort.options.map((choice) => choice.id).join(), effort.currentValue]
          : undefined,
      ];
    }),
  );

describe("KiroProvider", () => {
  // `whoami` outputs recorded from Kiro CLI 2.27.0.
  it.effect("asks for kiro-cli login when Kiro is signed out", () =>
    Effect.gen(function* () {
      const { snapshot } = yield* check({
        "--version": { stdout: "kiro-cli 2.27.0\n", code: 0 },
        "whoami --format json": { stdout: '{"account":null}\n', code: 1 },
      });
      assert.equal(snapshot.status, "error");
      assert.equal(snapshot.version, "2.27.0");
      assert.equal(snapshot.auth.status, "unauthenticated");
      assert.include(snapshot.message ?? "", "kiro-cli login");
    }),
  );

  it.effect("is ready once Kiro reports a signed-in account", () =>
    Effect.gen(function* () {
      const { snapshot } = yield* check({
        "--version": { stdout: "kiro-cli 2.27.0\n", code: 0 },
        "whoami --format json": { stdout: '{"accountType":"ApiKey","email":null}\n', code: 0 },
      });
      assert.equal(snapshot.status, "ready");
      assert.equal(snapshot.auth.status, "authenticated");
      // The version advisory is what the compatibility check and update UI read.
      assert.equal(snapshot.versionAdvisory?.currentVersion, "2.27.0");
      assert.isFalse(snapshot.versionAdvisory?.canUpdate);
    }),
  );

  // Shape of `kiro-cli chat --list-models --format json` on Kiro CLI 2.27.0, trimmed to three models.
  const KIRO_MODEL_LIST = JSON.stringify({
    models: [
      { model_name: "auto", model_id: "auto", description: "Models chosen by task" },
      { model_name: "claude-sonnet-4.5", model_id: "claude-sonnet-4.5" },
      { model_name: "claude-haiku-4.5", model_id: "claude-haiku-4.5" },
    ],
    default_model: "auto",
  });

  it.effect("lists the signed-in account's models with auto as the Kiro default", () =>
    Effect.gen(function* () {
      const { snapshot } = yield* check({
        "--version": { stdout: "kiro-cli 2.27.0\n", code: 0 },
        "whoami --format json": { stdout: '{"accountType":"SocialGitHub"}\n', code: 0 },
        "chat --list-models --format json": { stdout: `${KIRO_MODEL_LIST}\n`, code: 0 },
      });
      assert.deepEqual(
        snapshot.models.map((model) => [model.slug, model.name, model.isDefault === true]),
        [
          ["default", "auto", true],
          ["claude-sonnet-4.5", "claude-sonnet-4.5", false],
          ["claude-haiku-4.5", "claude-haiku-4.5", false],
        ],
      );
    }),
  );

  it.effect("gives every model, custom ones too, the agent picker Kiro's template lists", () =>
    Effect.gen(function* () {
      const { snapshot } = yield* check(
        {
          "--version": { stdout: "kiro-cli 2.27.0\n", code: 0 },
          "whoami --format json": { stdout: '{"accountType":"SocialGitHub"}\n', code: 0 },
          "chat --list-models --format json": { stdout: KIRO_MODEL_LIST, code: 0 },
        },
        {
          template: {
            configOptions: [
              {
                type: "select",
                id: "mode",
                name: "Mode",
                currentValue: "vibe",
                options: [
                  { value: "vibe", name: "Default" },
                  { value: "reviewer", name: "reviewer" },
                ],
              },
            ],
          },
          settings: { ...settings, customModels: ["my-model"] },
        },
      );
      assert.deepEqual(
        snapshot.models.map((model) => [
          model.slug,
          model.capabilities?.optionDescriptors?.flatMap((descriptor) =>
            descriptor.type === "select" && descriptor.id === "mode"
              ? descriptor.options.map((choice) => choice.id)
              : [],
          ),
        ]),
        [
          ["default", ["vibe", "reviewer"]],
          ["claude-sonnet-4.5", ["vibe", "reviewer"]],
          ["claude-haiku-4.5", ["vibe", "reviewer"]],
          ["my-model", ["vibe", "reviewer"]],
        ],
      );
    }),
  );

  it.effect("takes each model's reasoning levels from Kiro, and the table where it says none", () =>
    Effect.gen(function* () {
      const { snapshot, sessionHomes } = yield* check(
        signedIn([
          "auto",
          "claude-sonnet-5.5",
          "claude-unreleased",
          "claude-opus-4.6",
          "claude-sonnet-5",
        ]),
        { session: KIRO_SESSION },
      );
      assert.deepEqual(effortsBySlug(snapshot), {
        default: undefined,
        "claude-sonnet-5.5": ["low,medium", "low"],
        "claude-unreleased": ["low,high", "high"],
        "claude-opus-4.6": undefined,
        "claude-sonnet-5": ["low,medium,high,xhigh,max", "high"],
      });
      // The session ran in a throwaway home, away from the user's MCP servers and history.
      const [home] = sessionHomes;
      assert.include(home, "t3-kiro-probe-");
      const fileSystem = yield* FileSystem.FileSystem;
      assert.isFalse(yield* fileSystem.exists(home!));
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("asks Kiro for levels only until it has answered for every listed model", () =>
    Effect.gen(function* () {
      const efforts = yield* Ref.make<KiroModelEfforts>(new Map());
      const models = ["auto", "claude-sonnet-5.5"];
      const failed = yield* check(signedIn(models), { efforts });
      const answered = yield* check(signedIn(models), { efforts, session: KIRO_SESSION });
      const cached = yield* check(signedIn(models), { efforts, session: KIRO_SESSION });
      const added = yield* check(signedIn([...models, "claude-unreleased"]), {
        efforts,
        session: KIRO_SESSION,
      });

      assert.deepEqual(effortsBySlug(failed.snapshot)["claude-sonnet-5.5"], [
        "low,medium,high,xhigh,max",
        "high",
      ]);
      assert.deepEqual(effortsBySlug(cached.snapshot)["claude-sonnet-5.5"], ["low,medium", "low"]);
      assert.deepEqual(
        [answered, cached, added].map((run) => run.sessionHomes.length),
        [1, 0, 1],
      );
    }),
  );

  it.effect("never lists models while signed out, where listing would start a browser login", () =>
    Effect.gen(function* () {
      const { snapshot, invoked } = yield* check({
        "--version": { stdout: "kiro-cli 2.27.0\n", code: 0 },
        "whoami --format json": { stdout: '{"account":null}\n', code: 1 },
        "chat --list-models --format json": { stdout: `${KIRO_MODEL_LIST}\n`, code: 0 },
      });
      assert.notInclude(invoked, "chat --list-models --format json");
      assert.deepEqual(
        snapshot.models.map((model) => model.slug),
        ["default"],
      );
    }),
  );
});
