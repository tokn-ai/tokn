import { useEffect, useState } from "react";
import { Check, Copy, RefreshCw } from "lucide-react";
import { ErrorMessage, PageHeading } from "../components/Feedback";
import { useGateway } from "../lib/gateway";
import { api } from "../lib/tauri";
import { useResource } from "../lib/useResource";
import "./gateway.css";

type Operation = "start" | "stop" | "reload";

const commands = {
  start: api.start,
  stop: api.stop,
  reload: api.reload,
};

const progress = {
  start: "Starting gateway…",
  stop: "Stopping Tokn’s gateway process…",
  reload: "Reloading configuration…",
};

const worker_labels = {
  current: "Current",
  stale: "Stale",
  exiting: "Draining",
};

export function Gateway({ active }: { active: boolean }) {
  const gateway = useGateway();
  const configuration = useResource(api.gatewayConfiguration);
  const runtime = useResource(api.runtimeStatus);
  const [pending, setPending] = useState<Operation | null>(null);
  const [action_error, setActionError] = useState("");
  const [message, setMessage] = useState("");
  const [copy_error, setCopyError] = useState("");
  const [copied, setCopied] = useState("");

  useEffect(() => {
    if (!active || pending) return;
    const timer = window.setInterval(() => void runtime.refresh(), 5000);
    return () => window.clearInterval(timer);
  }, [active, pending, runtime.refresh]);

  useEffect(() => {
    if (!copied) return;
    const timer = window.setTimeout(() => setCopied(""), 2000);
    return () => window.clearTimeout(timer);
  }, [copied]);

  const live = runtime.error ? undefined : runtime.data;
  const managed = gateway.data?.ownership === "managed";
  const can_start =
    live === null && gateway.data?.ownership === "none" && !gateway.error;
  const can_reload = !!live;
  const endpoint = gateway.data?.address
    ? `http://${gateway.data.address}/v1`
    : "";
  const workers = live?.workers ?? [];
  const serving = workers.filter(
    (worker) => worker.weight > 0 && worker.state !== "exiting",
  ).length;

  async function refresh() {
    await Promise.all([
      configuration.refresh(),
      runtime.refresh(),
      gateway.refresh(),
    ]);
  }

  async function act(operation: Operation) {
    if (pending) return;
    setPending(operation);
    setActionError("");
    setMessage("");
    try {
      const result = await commands[operation]();
      setMessage(
        typeof result === "string"
          ? result
          : operation === "start"
            ? "Gateway started."
            : "Tokn released its gateway process.",
      );
    } catch (error) {
      setActionError(String(error));
    } finally {
      await refresh();
      setPending(null);
    }
  }

  async function copy(value: string) {
    setCopyError("");
    try {
      await navigator.clipboard.writeText(value);
      setCopied(value);
    } catch {
      setCopyError("Couldn’t copy the address. Select it to copy manually.");
    }
  }

  return (
    <div className="gateway-page">
      <PageHeading title="Gateway">
        <button
          type="button"
          disabled={!!pending || configuration.loading}
          onClick={() => void refresh()}
        >
          <RefreshCw size={14} aria-hidden="true" />
          Refresh
        </button>
      </PageHeading>

      <section className="gateway-section" aria-labelledby="frontend-heading">
        <header>
          <h2 id="frontend-heading">Frontend</h2>
          <span className={`badge ${live ? "enabled" : ""}`} role="status">
            {live
              ? `Listening · PID ${live.frontend_pid}`
              : live === null
                ? "Offline"
                : runtime.error
                  ? "Status unavailable"
                  : "Checking…"}
          </span>
        </header>
        <ErrorMessage error={runtime.error} />
        <ErrorMessage error={configuration.error} />
        <ErrorMessage error={copy_error} />
        {configuration.data && (
          <div className="table-wrap gateway-table">
            <table>
              <caption>Configured listeners</caption>
              <thead>
                <tr>
                  <th scope="col">Listener</th>
                  <th scope="col">Type</th>
                  <th scope="col">Bind address</th>
                  <th scope="col">Client authentication</th>
                </tr>
              </thead>
              <tbody>
                {configuration.data.listeners.map((listener) => (
                  <tr key={listener.id}>
                    <th scope="row">{listener.id}</th>
                    <td>
                      {listener.kind === "llm_api" ? "API" : "Forward proxy"}
                    </td>
                    <td>
                      <code>{listener.address}</code>
                    </td>
                    <td>
                      {listener.client_auth === "local_keys"
                        ? "Local keys"
                        : listener.client_auth === "none"
                          ? "None"
                          : "—"}
                    </td>
                  </tr>
                ))}
                {configuration.data.listeners.length === 0 && (
                  <tr>
                    <td colSpan={4}>No listeners are configured.</td>
                  </tr>
                )}
              </tbody>
            </table>
            {endpoint && (
              <div className="gateway-copy-row">
                <span>Default API base URL</span>
                <code>{endpoint}</code>
                <button
                  type="button"
                  aria-label="Copy API base URL"
                  onClick={() => void copy(endpoint)}
                >
                  {copied === endpoint ? (
                    <Check size={14} />
                  ) : (
                    <Copy size={14} />
                  )}
                  <span aria-live="polite">
                    {copied === endpoint ? "Copied" : "Copy"}
                  </span>
                </button>
              </div>
            )}
          </div>
        )}
        {configuration.loading && !configuration.data && (
          <p className="gateway-note" role="status">
            Loading configured listeners…
          </p>
        )}
      </section>

      <section className="gateway-section" aria-labelledby="backend-heading">
        <header>
          <h2 id="backend-heading">Backend</h2>
          {live && (
            <span className={`badge ${serving ? "enabled" : ""}`}>
              {serving} serving
            </span>
          )}
        </header>
        {workers.length ? (
          <div className="table-wrap gateway-table">
            <table>
              <caption className="sr-only">Gateway workers</caption>
              <thead>
                <tr>
                  <th scope="col">Worker</th>
                  <th scope="col">Version</th>
                  <th scope="col">State</th>
                  <th scope="col">Traffic weight</th>
                  <th scope="col">In flight</th>
                </tr>
              </thead>
              <tbody>
                {workers.map((worker) => (
                  <tr key={worker.worker_id}>
                    <th scope="row">
                      <code>{worker.worker_id}</code>
                      {worker.worker_id === live?.main_worker_id && (
                        <small>Primary</small>
                      )}
                    </th>
                    <td>{worker.version ?? "—"}</td>
                    <td>{worker_labels[worker.state]}</td>
                    <td>{worker.weight.toLocaleString()}</td>
                    <td>{worker.in_flight.toLocaleString()}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <p className="gateway-note" role="status">
            {live
              ? "The frontend is listening. No workers are registered."
              : live === null
                ? "Workers appear when the gateway starts."
                : runtime.error
                  ? "Worker status is unavailable."
                  : "Checking for workers…"}
          </p>
        )}
      </section>

      <section className="gateway-section" aria-labelledby="management-heading">
        <header>
          <h2 id="management-heading">Management</h2>
        </header>
        <ErrorMessage
          error={
            action_error || gateway.error || gateway.data?.last_error || ""
          }
        />
        <div className="gateway-management">
          <div>
            <strong>
              {pending
                ? progress[pending]
                : managed
                  ? "Managed by Tokn"
                  : live
                    ? "Started outside Tokn"
                    : "Local gateway"}
            </strong>
            {configuration.data && (
              <code>{configuration.data.config_path}</code>
            )}
          </div>
          <div className="actions">
            <button
              type="button"
              className={managed ? "" : "primary"}
              disabled={!!pending || (!managed && !can_start)}
              onClick={() => void act(managed ? "stop" : "start")}
            >
              {managed ? "Stop gateway" : "Start gateway"}
            </button>
            <button
              type="button"
              disabled={!!pending || !can_reload}
              onClick={() => void act("reload")}
            >
              Reload configuration
            </button>
          </div>
        </div>
        {managed && (
          <p className="gateway-management-hint">
            Stop releases the process Tokn started. Other workers can keep the
            frontend running.
          </p>
        )}
        {message && (
          <p className="gateway-management-hint" role="status">
            {message}
          </p>
        )}
      </section>
    </div>
  );
}
