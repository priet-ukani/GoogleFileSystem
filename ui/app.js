const $ = (selector) => document.querySelector(selector);
const state = { files: [], cluster: null };

async function api(url, options = {}) {
  const response = await fetch(url, options);
  const data = response.headers.get("content-type")?.includes("application/json")
    ? await response.json()
    : null;
  if (!response.ok) {
    throw new Error(data?.error || data?.message || `Request failed (${response.status})`);
  }
  return { response, data };
}

function bytes(value) {
  if (!value) return "0 B";
  const units = ["B", "KB", "MB", "GB"];
  let size = value, unit = 0;
  while (size >= 1024 && unit < units.length - 1) {
    size /= 1024;
    unit += 1;
  }
  return `${size.toFixed(unit ? 1 : 0)} ${units[unit]}`;
}

function setMessage(element, message, isError = false) {
  element.textContent = message;
  element.classList.toggle("error", isError);
}

function renderFiles() {
  const query = $("#search").value.trim().toLowerCase();
  const visible = state.files.filter((path) => path.toLowerCase().includes(query));
  const body = $("#file-rows");
  body.replaceChildren();
  if (!visible.length) {
    const row = document.createElement("tr");
    const cell = document.createElement("td");
    cell.colSpan = 4;
    cell.className = "empty";
    cell.textContent = state.files.length ? "No paths match your search." : "No files yet. Create a file or upload your first object.";
    row.append(cell);
    body.append(row);
  }
  visible.forEach((path) => {
    const row = document.createElement("tr");
    const name = document.createElement("td");
    const nameWrap = document.createElement("div");
    nameWrap.className = "file-name";
    const icon = document.createElement("span");
    icon.className = "file-icon";
    icon.textContent = "▤";
    const label = document.createElement("span");
    label.textContent = path;
    nameWrap.append(icon, label);
    name.append(nameWrap);
    const size = document.createElement("td");
    size.className = "mono";
    size.textContent = "…";
    const type = document.createElement("td");
    const kind = document.createElement("span");
    kind.className = "kind";
    kind.textContent = "FILE";
    type.append(kind);
    const actions = document.createElement("td");
    const actionWrap = document.createElement("div");
    actionWrap.className = "row-actions";
    const download = document.createElement("button");
    download.type = "button";
    download.textContent = "Download";
    download.addEventListener("click", () => downloadFile(path));
    const info = document.createElement("button");
    info.type = "button";
    info.textContent = "Details";
    info.addEventListener("click", () => showDetails(path));
    actionWrap.append(download, info);
    actions.append(actionWrap);
    row.append(name, size, type, actions);
    body.append(row);
    api(`/v1/files/info?path=${encodeURIComponent(path)}`)
      .then(({ data }) => { size.textContent = bytes(data.length); })
      .catch(() => { size.textContent = "Unavailable"; });
  });
  $("#file-count").textContent = state.files.length;
  $("#file-summary").textContent = `${visible.length} shown · ${state.files.length} total`;
}

async function refreshFiles() {
  const { data } = await api("/v1/files");
  state.files = data.files || [];
  renderFiles();
}

function renderCluster(data) {
  state.cluster = data;
  const nodes = data.live_servers || [];
  $("#node-count").textContent = nodes.length;
  $("#repair-count").textContent = data.under_replicated_chunks ?? "—";
  $("#replication").textContent = data.replication_factor ? `${data.replication_factor}×` : "—";
  const list = $("#node-list");
  list.replaceChildren();
  if (!nodes.length) {
    const empty = document.createElement("div");
    empty.className = "empty";
    empty.textContent = "No active storage nodes are reporting heartbeats.";
    list.append(empty);
  }
  nodes.forEach((node) => {
    const card = document.createElement("article");
    card.className = "node-card";
    const title = document.createElement("div");
    title.className = "node-title";
    const name = document.createElement("strong");
    name.textContent = node.server_id;
    const dot = document.createElement("span");
    dot.className = "node-dot";
    dot.title = "Active";
    title.append(name, dot);
    const url = document.createElement("div");
    url.className = "node-url";
    url.textContent = node.url;
    const seen = document.createElement("div");
    seen.className = "node-time";
    seen.textContent = node.last_seen ? `Heartbeat ${new Date(node.last_seen * 1000).toLocaleTimeString()}` : "Heartbeat received";
    card.append(title, url, seen);
    list.append(card);
  });
}

async function refreshDashboard() {
  try {
    const [{ data: cluster }, { data: files }] = await Promise.all([
      api("/v1/cluster"),
      api("/v1/files")
    ]);
    renderCluster(cluster);
    state.files = files.files || [];
    renderFiles();
    $("#last-updated").textContent = `Updated ${new Date().toLocaleTimeString()}`;
    $("#master-url").textContent = window.location.origin;
  } catch (error) {
    $("#last-updated").textContent = "Master unavailable";
    $("#node-list").textContent = error.message;
  }
}

async function downloadFile(path) {
  try {
    const { response } = await api(`/v1/files/download?path=${encodeURIComponent(path)}`);
    const blob = await response.blob();
    const link = document.createElement("a");
    const url = URL.createObjectURL(blob);
    link.href = url;
    link.download = path.split("/").pop() || "download";
    link.click();
    URL.revokeObjectURL(url);
  } catch (error) {
    window.alert(`Download failed: ${error.message}`);
  }
}

async function showDetails(path) {
  try {
    const { data } = await api(`/v1/files/info?path=${encodeURIComponent(path)}`);
    window.alert(`Path: ${data.path}\nSize: ${bytes(data.length)}\nStorage: distributed chunks`);
  } catch (error) {
    window.alert(error.message);
  }
}

$("#search").addEventListener("input", renderFiles);
$("#refresh").addEventListener("click", refreshDashboard);
$("#reload-files").addEventListener("click", refreshFiles);
$("#new-file").addEventListener("click", () => {
  $("#create-message").textContent = "";
  $("#create-dialog").showModal();
});
$("#create-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const button = $("#create-submit");
  button.disabled = true;
  try {
    await api("/v1/files", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ path: $("#new-path").value.trim() })
    });
    $("#create-dialog").close();
    $("#create-form").reset();
    await refreshDashboard();
  } catch (error) {
    setMessage($("#create-message"), error.message, true);
  } finally {
    button.disabled = false;
  }
});

const fileInput = $("#upload-file");
const dropzone = $("#dropzone");
fileInput.addEventListener("change", () => {
  const file = fileInput.files[0];
  $("#selected-file").textContent = file ? `${file.name} · ${bytes(file.size)}` : "Maximum upload size: 16 MB";
  if (file && !$("#upload-path").value) $("#upload-path").value = `/${file.name}`;
});
["dragenter", "dragover"].forEach((name) => dropzone.addEventListener(name, (event) => {
  event.preventDefault();
  dropzone.classList.add("dragover");
}));
["dragleave", "drop"].forEach((name) => dropzone.addEventListener(name, (event) => {
  event.preventDefault();
  dropzone.classList.remove("dragover");
}));
dropzone.addEventListener("drop", (event) => {
  const file = event.dataTransfer.files[0];
  if (!file) return;
  fileInput.files = event.dataTransfer.files;
  fileInput.dispatchEvent(new Event("change"));
});
$("#upload-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const file = fileInput.files[0];
  if (!file) return;
  const button = $("#upload-submit");
  button.disabled = true;
  setMessage($("#upload-message"), "Uploading and replicating chunks…");
  try {
    const body = new FormData();
    body.append("file", file);
    body.append("path", $("#upload-path").value.trim());
    await api("/v1/files/upload", { method: "POST", body });
    setMessage($("#upload-message"), "Upload complete.");
    $("#upload-form").reset();
    $("#selected-file").textContent = "Maximum upload size: 16 MB";
    await refreshDashboard();
  } catch (error) {
    setMessage($("#upload-message"), error.message, true);
  } finally {
    button.disabled = false;
  }
});

refreshDashboard();
window.setInterval(refreshDashboard, 10000);
