import { useEffect, useRef, useState } from "react";
import {
  ArrowLeft,
  ArrowRight,
  FileCode2,
  Info,
  LoaderCircle,
  RefreshCw,
  Save,
} from "lucide-react";
import { api } from "../lib/tauri";
import { useResource } from "../lib/useResource";
import { Empty, ErrorMessage, PageHeading } from "../components/Feedback";
import { Modal } from "../components/Modal";
import { RoutingBrowser } from "../components/routing/RoutingBrowser";
import { RoutingEditor } from "../components/routing/RoutingEditor";
import "./routing.css";

type ApplyState = "unknown" | "pending" | "applied" | "unconfirmed";

export function Routing() {
  const resource = useResource(api.routing);
  const page = useRef<HTMLDivElement>(null);
  const [draft, setDraft] = useState("");
  const [operation, setOperation] = useState<"saving" | "applying" | null>(
    null,
  );
  const [apply_state, setApplyState] = useState<ApplyState>("unknown");
  const [error, setError] = useState("");
  const [message, setMessage] = useState("");
  const [view, setView] = useState<"browse" | "editor">("browse");
  const [confirm_reload, setConfirmReload] = useState(false);

  useEffect(() => {
    if (resource.data) {
      setDraft(resource.data.routing_toml);
    }
  }, [resource.data]);

  const dirty = !!resource.data && draft !== resource.data.routing_toml;
  const busy = operation !== null;
  const document = resource.data;
  const editing = view === "editor";

  useEffect(() => {
    if (editing) page.current?.scrollIntoView({ block: "start" });
  }, [editing]);

  const status = (() => {
    if (operation === "saving") return "Validating and saving…";
    if (operation === "applying") return "Applying to gateway…";
    if (resource.loading) return "Reading configuration…";
    if (resource.error) return "Showing the last loaded policy";
    if (dirty) return editing ? "Unsaved changes" : "Unsaved editor draft";
    switch (apply_state) {
      case "pending":
        return "Saved to disk · ready to apply";
      case "applied":
        return message || "Gateway reloaded";
      case "unconfirmed":
        return "Saved to disk · apply unconfirmed";
      case "unknown":
        return "Saved configuration";
    }
  })();

  async function save() {
    if (!document || !dirty || busy || resource.loading) return;
    setOperation("saving");
    setError("");
    setMessage("");
    try {
      resource.setData(await api.saveRouting(document, draft));
      setApplyState("pending");
    } catch (error) {
      setError(String(error));
    } finally {
      setOperation(null);
    }
  }

  async function apply() {
    if (!document || dirty || busy || resource.loading || resource.error)
      return;
    setOperation("applying");
    setError("");
    setMessage("");
    try {
      setMessage(await api.reload());
      setApplyState("applied");
    } catch (error) {
      setApplyState("unconfirmed");
      setError(String(error));
    } finally {
      setOperation(null);
    }
  }

  async function readFromDisk() {
    if (busy || resource.loading) return;
    setError("");
    setMessage("");
    setApplyState("unknown");
    await resource.refresh();
  }

  return (
    <div className="routing-page" ref={page}>
      <PageHeading title="Routing">
        <div className="actions routing-page-actions">
          <button
            type="button"
            className="routing-refresh"
            disabled={busy || resource.loading}
            aria-label="Reload configuration from disk"
            title="Reload configuration from disk"
            onClick={() =>
              dirty ? setConfirmReload(true) : void readFromDisk()
            }
          >
            <RefreshCw size={15} aria-hidden="true" />
          </button>
          {document && (
            <button
              type="button"
              disabled={busy || resource.loading}
              onClick={() => setView(editing ? "browse" : "editor")}
            >
              {editing ? (
                <ArrowLeft size={15} aria-hidden="true" />
              ) : (
                <FileCode2 size={15} aria-hidden="true" />
              )}
              {editing ? "Browse policy" : dirty ? "Open draft" : "Edit policy"}
            </button>
          )}
        </div>
      </PageHeading>

      <ErrorMessage error={error || resource.error} />

      {!!document?.overlay_paths.length && (
        <details className="routing-overlay">
          <summary>
            <Info size={15} aria-hidden="true" />
            {document.overlay_paths.length}{" "}
            {document.overlay_paths.length === 1
              ? "fragment can"
              : "fragments can"}{" "}
            override this policy
          </summary>
          <p>
            The editor changes the primary file. Fragments may override its
            profiles and model scores.
          </p>
          <ul>
            {document.overlay_paths.map((path) => (
              <li key={path}>
                <code>{path}</code>
              </li>
            ))}
          </ul>
        </details>
      )}
      {document ? (
        <>
          <div className="routing-save-bar">
            <div className="routing-save-state" role="status">
              <span
                className={`routing-state-dot ${dirty || apply_state === "pending" || apply_state === "unconfirmed" ? "routing-state-pending" : apply_state === "applied" ? "routing-state-applied" : ""}`}
                aria-hidden="true"
              />
              {status}
            </div>
            <div className="routing-save-actions">
              {editing && (
                <button
                  type="button"
                  className={dirty ? "primary" : ""}
                  disabled={busy || !dirty || resource.loading}
                  onClick={() => void save()}
                >
                  {operation === "saving" ? (
                    <LoaderCircle
                      size={15}
                      className="routing-spinning"
                      aria-hidden="true"
                    />
                  ) : (
                    <Save size={15} aria-hidden="true" />
                  )}
                  {operation === "saving" ? "Saving…" : "Validate & save"}
                </button>
              )}
              <button
                type="button"
                className={!dirty && apply_state === "pending" ? "primary" : ""}
                disabled={busy || dirty || resource.loading || !!resource.error}
                onClick={() => void apply()}
              >
                {operation === "applying" ? (
                  <LoaderCircle
                    size={15}
                    className="routing-spinning"
                    aria-hidden="true"
                  />
                ) : (
                  <ArrowRight size={15} aria-hidden="true" />
                )}
                {operation === "applying" ? "Applying…" : "Apply to gateway"}
              </button>
            </div>
          </div>
          <div hidden={editing}>
            {document.overview ? (
              <RoutingBrowser
                overview={document.overview}
                schema={document.schema}
                config_path={document.config_path}
                disabled={busy || resource.loading}
                onEdit={() => setView("editor")}
              />
            ) : (
              <div className="routing-overview-unavailable">
                <h2>Routing summary unavailable</h2>
                <p>Correct and save the policy to rebuild this list.</p>
                <ErrorMessage
                  error={
                    document.overview_error ||
                    "The saved policy could not be summarized."
                  }
                />
                <button type="button" onClick={() => setView("editor")}>
                  Edit policy
                </button>
              </div>
            )}
          </div>
          <div hidden={!editing}>
            <RoutingEditor
              document={document}
              draft={draft}
              visible={editing}
              disabled={busy || resource.loading}
              onChange={(value) => {
                setDraft(value);
                setMessage("");
              }}
            />
          </div>
        </>
      ) : (
        <Empty>
          {resource.loading ? (
            <span className="routing-loading" role="status">
              <LoaderCircle
                size={17}
                className="routing-spinning"
                aria-hidden="true"
              />
              Loading routing configuration…
            </span>
          ) : (
            <button type="button" onClick={() => void readFromDisk()}>
              <RefreshCw size={15} aria-hidden="true" /> Try again
            </button>
          )}
        </Empty>
      )}
      {confirm_reload && (
        <Modal
          title="Reload routing configuration?"
          onClose={() => setConfirmReload(false)}
        >
          <p className="routing-confirm-description">
            This replaces your unsaved routing draft with the file on disk. Your
            draft is kept if the file cannot be read.
          </p>
          <div className="actions routing-confirm-actions">
            <button type="button" onClick={() => setConfirmReload(false)}>
              Keep editing
            </button>
            <button
              type="button"
              className="danger"
              onClick={() => {
                setConfirmReload(false);
                void readFromDisk();
              }}
            >
              Discard draft & reload
            </button>
          </div>
        </Modal>
      )}
    </div>
  );
}
