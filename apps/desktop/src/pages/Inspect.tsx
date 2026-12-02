import { createElement } from "react";
import "../inspect/app";

export default function Inspect() {
  return (
    <div
      className="inspector-container"
      aria-label="Request and session inspector"
    >
      {createElement("inspect-app")}
    </div>
  );
}
