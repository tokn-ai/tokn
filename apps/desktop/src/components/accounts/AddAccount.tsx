import { useEffect, useRef, useState, type RefObject } from "react";
import { listen } from "@tauri-apps/api/event";
import { Check, Copy, KeyRound, LoaderCircle, RefreshCw } from "lucide-react";
import { api } from "../../lib/tauri";
import { useResource } from "../../lib/useResource";
import type {
  AccountImport,
  LoginProgress,
  LoginTicket,
} from "../../lib/types";
import { ErrorMessage } from "../Feedback";
import { Modal } from "../Modal";

export function AddAccount({
  onSaved,
  onClose,
  return_focus,
}: {
  onSaved: () => Promise<void>;
  onClose: () => void;
  return_focus: RefObject<HTMLElement | null>;
}) {
  const providers = useResource(api.accountProviders);
  const [provider_id, setProvider] = useState("");
  const provider =
    providers.data?.find((item) => item.id === provider_id) ??
    providers.data?.[0];
  const [id, setId] = useState("");
  const [method, setMethod] = useState<"login" | "import">("import");
  const [source, setSource] = useState("string");
  const [flavor, setFlavor] = useState<AccountImport["flavor"]>("api_key");
  const [value, setValue] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [ticket, setTicket] = useState<LoginTicket>();
  const [phase, setPhase] = useState("");
  const [copied, setCopied] = useState("");
  const login_ref = useRef<string | undefined>(undefined);
  const mounted = useRef(true);
  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
      if (login_ref.current) void api.cancelAccountLogin(login_ref.current);
    };
  }, []);
  useEffect(() => {
    setMethod(provider?.device_login ? "login" : "import");
    setSource(
      provider?.sources.includes("string")
        ? "string"
        : (provider?.sources[0] ?? ""),
    );
    setFlavor(provider?.default_flavor ?? "api_key");
    setValue("");
  }, [provider?.id]);

  async function save() {
    if (!provider) return;
    setBusy(true);
    setError("");
    try {
      const request = {
        id: id.trim(),
        provider: provider.id,
        source,
        flavor,
        value,
      };
      setValue("");
      await api.importAccount(request);
      await onSaved();
      onClose();
    } catch (error) {
      setError(String(error));
    } finally {
      if (mounted.current) setBusy(false);
    }
  }
  async function login() {
    if (!provider) return;
    setBusy(true);
    setError("");
    setCopied("");
    setPhase("Requesting a device code…");
    let unlisten: (() => void) | undefined;
    try {
      unlisten = await listen<LoginProgress>(
        "account-login-progress",
        ({ payload }) => {
          if (payload.login_id === login_ref.current)
            setPhase(
              payload.phase === "saving"
                ? "Saving account…"
                : "Waiting for browser sign-in…",
            );
        },
      );
      const next = await api.beginAccountLogin(id.trim(), provider.id);
      login_ref.current = next.login_id;
      if (!mounted.current) {
        await api.cancelAccountLogin(next.login_id);
        return;
      }
      setTicket(next);
      setPhase("Waiting for browser sign-in…");
      await api.completeAccountLogin(next.login_id);
      await onSaved();
      onClose();
    } catch (error) {
      if (mounted.current) setError(String(error));
    } finally {
      unlisten?.();
      login_ref.current = undefined;
      if (mounted.current) {
        setBusy(false);
        setTicket(undefined);
        setPhase("");
      }
    }
  }
  async function copy(value: string, kind: string) {
    try {
      await navigator.clipboard.writeText(value);
      setCopied(kind);
    } catch {
      setError("Unable to copy. Select and copy the address or code manually.");
    }
  }
  const login_available = Boolean(provider?.device_login);
  const import_available = Boolean(provider?.sources.length);
  const use_login =
    login_available && (method === "login" || !import_available);

  return (
    <Modal
      title="Add account"
      class_name="account-add-modal"
      return_focus={return_focus}
      busy={busy}
      onClose={onClose}
    >
      <ErrorMessage error={providers.error || error} />
      {providers.loading ? (
        <div className="account-login-progress" role="status">
          <LoaderCircle
            className="accounts-loading-icon"
            size={16}
            aria-hidden="true"
          />
          Loading providers…
        </div>
      ) : providers.error && !provider ? (
        <div className="account-provider-error">
          <button type="button" onClick={() => void providers.refresh()}>
            <RefreshCw size={15} />
            Try again
          </button>
        </div>
      ) : !provider ? (
        <p>No credential providers are enabled in your configuration.</p>
      ) : (
        <>
          {!phase && (
            <fieldset disabled={busy} className="account-form">
              <label>
                Provider
                <select
                  value={provider.id}
                  onChange={(event) => {
                    setProvider(event.target.value);
                    setError("");
                  }}
                >
                  {providers.data?.map((item) => (
                    <option key={item.id}>{item.id}</option>
                  ))}
                </select>
              </label>
              {login_available && import_available && (
                <div
                  className="account-method-options"
                  role="group"
                  aria-label="Connection method"
                >
                  <button
                    type="button"
                    aria-pressed={use_login}
                    onClick={() => {
                      setMethod("login");
                      setValue("");
                      setError("");
                    }}
                  >
                    Sign in
                  </button>
                  <button
                    type="button"
                    aria-pressed={!use_login}
                    onClick={() => {
                      setMethod("import");
                      setError("");
                    }}
                  >
                    Import credential
                  </button>
                </div>
              )}
              {use_login ? (
                <p className="account-help">
                  Tokn will give you a one-time code to enter on your provider’s
                  sign-in page.
                </p>
              ) : import_available ? (
                <>
                  <div className="account-import-fields">
                    <label>
                      Import from
                      <select
                        value={source}
                        onChange={(event) => {
                          setSource(event.target.value);
                          setValue("");
                        }}
                      >
                        {provider.sources.map((item) => (
                          <option value={item} key={item}>
                            {(
                              {
                                string: "Paste credential",
                                env: "Environment variable",
                                file: "Credential file",
                              } as Record<string, string>
                            )[item] ?? item}
                          </option>
                        ))}
                      </select>
                    </label>
                    {["string", "env", "file"].includes(source) && (
                      <label>
                        Credential type
                        <select
                          value={flavor}
                          onChange={(event) =>
                            setFlavor(
                              event.target.value as AccountImport["flavor"],
                            )
                          }
                        >
                          {provider.api_key && (
                            <option value="api_key">API key</option>
                          )}
                          {provider.refresh_token && (
                            <option value="refresh_token">Refresh token</option>
                          )}
                        </select>
                      </label>
                    )}
                  </div>
                  <label>
                    {source === "string"
                      ? "Credential"
                      : source === "env"
                        ? "Environment variable name"
                        : source === "file"
                          ? "File path"
                          : "Source value (optional)"}
                    <input
                      type={source === "string" ? "password" : "text"}
                      value={value}
                      onChange={(event) => setValue(event.target.value)}
                      autoComplete="off"
                      spellCheck={false}
                    />
                  </label>
                  {source === "env" && (
                    <p className="muted">
                      The variable must be available to the desktop process.
                    </p>
                  )}
                </>
              ) : (
                <p className="account-help">
                  This provider has no available connection methods.
                </p>
              )}
              {(login_available || import_available) && (
                <details className="account-add-options">
                  <summary>Account ID (optional)</summary>
                  <input
                    aria-label="Account ID"
                    value={id}
                    maxLength={128}
                    onChange={(event) => setId(event.target.value)}
                    placeholder="Assign automatically"
                    autoComplete="off"
                  />
                  <p className="account-help">
                    Leave blank to assign a unique ID from your provider
                    identity.
                  </p>
                </details>
              )}
              <button
                type="button"
                className="primary"
                disabled={
                  !use_login &&
                  (!import_available ||
                    !source ||
                    (["string", "env", "file"].includes(source) &&
                      !value.trim()))
                }
                onClick={() => void (use_login ? login() : save())}
              >
                {use_login && <KeyRound size={15} aria-hidden="true" />}
                {use_login ? "Get sign-in code" : "Verify and add account"}
              </button>
            </fieldset>
          )}
          {busy && (
            <div className="account-login-progress" role="status">
              <LoaderCircle
                className="accounts-loading-icon"
                size={16}
                aria-hidden="true"
              />
              {phase || "Importing and verifying credential…"}
            </div>
          )}
          {ticket && (
            <div className="account-device-ticket">
              <p>Open this address in your browser and enter the code:</p>
              <div className="account-device-address">
                <span className="account-id">{ticket.verification_uri}</span>
                <button
                  aria-label="Copy sign-in address"
                  onClick={() => void copy(ticket.verification_uri, "address")}
                >
                  {copied === "address" ? (
                    <Check size={15} />
                  ) : (
                    <Copy size={15} />
                  )}
                </button>
              </div>
              <div className="account-device-code">
                <strong>{ticket.user_code}</strong>
                <button onClick={() => void copy(ticket.user_code, "code")}>
                  {copied === "code" ? <Check size={15} /> : <Copy size={15} />}
                  {copied === "code" ? "Copied" : "Copy code"}
                </button>
              </div>
              <p>
                Code expires after {Math.ceil(ticket.expires_in / 60)} minutes.
              </p>
              <button
                disabled={phase === "Saving account…"}
                onClick={() =>
                  void api
                    .cancelAccountLogin(ticket.login_id)
                    .catch((error) => setError(String(error)))
                }
              >
                Cancel login
              </button>
            </div>
          )}
        </>
      )}
    </Modal>
  );
}
