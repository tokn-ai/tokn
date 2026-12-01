import { LitElement, html, nothing } from "lit";
import {
  formatTimestamp,
  requestKey,
  requestOutcome,
  requestPath,
} from "./format";
import type { RequestSummary, TimezoneMode } from "./types";
import { classificationSourceLabel } from "./request-classification";

export class RequestList extends LitElement {
  static properties = {
    requests: { attribute: false },
    selected_key: { type: String },
    timezone: { type: String },
  };

  declare requests: RequestSummary[];
  declare selected_key: string | undefined;
  declare timezone: TimezoneMode;

  createRenderRoot() {
    return this;
  }

  private selectRequest(request: RequestSummary) {
    this.dispatchEvent(
      new CustomEvent<RequestSummary>("request-select", {
        detail: request,
        bubbles: true,
        composed: true,
      }),
    );
  }

  render() {
    const requests = this.requests ?? [];
    return html`
      <ul class="request-list" aria-label="Requests">
        ${requests.map((request) => {
          const outcome = requestOutcome(request);
          const selected = this.selected_key === requestKey(request);
          const method = request.inbound_req_method;
          const path = requestPath(request);
          return html`
            <li>
              <button
                type="button"
                class="request-row ${selected ? "selected" : ""}"
                data-request-key=${requestKey(request)}
                aria-current=${selected ? "true" : "false"}
                @click=${() => this.selectRequest(request)}
              >
                <span class="request-route" title=${path}>
                  ${method ? html`<strong>${method}</strong>` : nothing}
                  <span>${path}</span>
                </span>
                <time
                  class="row-time"
                  datetime=${new Date(request.ts).toISOString()}
                  title=${formatTimestamp(request.ts, this.timezone)}
                  >${formatTimestamp(request.ts, this.timezone, true)}</time
                >
                <span class="row-context">
                  <span class="status ${outcome.tone}" title=${outcome.title}>
                    ${outcome.label}
                  </span>
                  ${
                    request.request_classification?.purpose === "compaction"
                      ? html`<span
                          class="request-classification-badge"
                          title=${classificationSourceLabel(request.request_classification.source)}
                          >Compaction</span
                        >`
                      : nothing
                  }
                  ${request.model ? html`<span title=${request.model}>${request.model}</span>` : nothing}
                  ${request.model && request.provider_id ? html`<span aria-hidden="true">·</span>` : nothing}
                  ${request.provider_id ? html`<span title=${request.provider_id}>${request.provider_id}</span>` : nothing}
                </span>
              </button>
            </li>
          `;
        })}
      </ul>
    `;
  }
}

customElements.define("request-list", RequestList);
