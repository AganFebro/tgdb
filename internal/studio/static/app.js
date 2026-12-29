(() => {
  "use strict";

  const STORAGE_KEY = "tgdb_studio_apikey";

  const state = {
    apiKey: localStorage.getItem(STORAGE_KEY) || "",
    tables: [],
    activeTable: null,
    rows: [],
    totalRows: 0,
    page: 0,
    limit: 50,
    buckets: [],
    activeBucket: null,
    objects: [],
    stats: null,
    sse: null,
    autoRefreshTimer: null,
    rowModalMode: "insert", // "insert" | "edit"
    editingRow: null,
  };

  const $ = (id) => document.getElementById(id);

  // --- Utilities ---

  function toast(msg, isError = false) {
    const el = document.createElement("div");
    el.className = "toast" + (isError ? " error" : "");
    el.textContent = msg;
    $("toast-container").appendChild(el);
    setTimeout(() => el.remove(), 4000);
  }

  function escapeHTML(str) {
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function formatBytes(bytes) {
    if (bytes === 0) return "0 B";
    const units = ["B", "KB", "MB", "GB"];
    const i = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
    return (bytes / Math.pow(1024, i)).toFixed(i === 0 ? 0 : 1) + " " + units[i];
  }

  function authHeaders(extra = {}) {
    const h = { ...extra };
    if (state.apiKey) {
      h["apikey"] = state.apiKey;
      h["Authorization"] = "Bearer " + state.apiKey;
    }
    return h;
  }

  async function apiFetch(path, opts = {}) {
    const headers = authHeaders(opts.headers || {});
    const res = await fetch(path, { ...opts, headers });
    const text = await res.text();
    let data = null;
    if (text) {
      try {
        data = JSON.parse(text);
      } catch {
        data = text;
      }
    }
    if (!res.ok) {
      const msg = (data && data.error) ? data.error : `HTTP ${res.status}`;
      throw new Error(msg);
    }
    return { res, data };
  }

  // --- Top Bar & Tabs ---

  function initTopbar() {
    const keyInput = $("api-key-input");
    keyInput.value = state.apiKey;

    $("toggle-key-btn").addEventListener("click", () => {
      keyInput.type = keyInput.type === "password" ? "text" : "password";
    });

    $("connect-btn").addEventListener("click", async () => {
      state.apiKey = keyInput.value.trim();
      localStorage.setItem(STORAGE_KEY, state.apiKey);
      await refreshAll();
      toast("Connected to TGDB");
    });

    keyInput.addEventListener("keydown", (e) => {
      if (e.key === "Enter") $("connect-btn").click();
    });

    $("checkpoint-btn").addEventListener("click", async () => {
      try {
        $("checkpoint-btn").disabled = true;
        const { data } = await apiFetch("/admin/v1/checkpoint", { method: "POST" });
        if (data && data.stats) {
          state.stats = data.stats;
          renderStats();
        }
        toast("Checkpoint completed");
      } catch (err) {
        toast("Checkpoint failed: " + err.message, true);
      } finally {
        $("checkpoint-btn").disabled = false;
      }
    });

    document.querySelectorAll(".tab").forEach((btn) => {
      btn.addEventListener("click", () => {
        const target = btn.dataset.tab;
        document.querySelectorAll(".tab").forEach((t) => t.classList.toggle("active", t === btn));
        document.querySelectorAll(".tab-panel").forEach((p) => p.classList.toggle("active", p.id === "tab-" + target));
        if (target === "storage") loadBuckets();
        if (target === "engine") loadStats();
      });
    });

    document.querySelectorAll(".modal-close").forEach((btn) => {
      btn.addEventListener("click", () => {
        btn.closest(".modal-backdrop").classList.add("hidden");
      });
    });
  }

  async function loadHealth() {
    try {
      const { data } = await apiFetch("/health");
      const badge = $("transport-badge");
      badge.textContent = "transport: " + (data.transport || "unknown");
      badge.className = "badge " + (data.transport === "telegram" ? "badge-ok" : "badge-info");
    } catch {
      $("transport-badge").textContent = "transport: offline";
      $("transport-badge").className = "badge badge-danger";
    }
  }

  async function refreshAll() {
    await loadHealth();
    await Promise.allSettled([loadTables(), loadStats(), loadBuckets()]);
  }

  // --- TABLE EDITOR ---

  async function loadTables() {
    try {
      const { data } = await apiFetch("/admin/v1/tables");
      state.tables = Array.isArray(data) ? data : [];
      renderTableList();
      populateRealtimeTables();
      if (state.activeTable) {
        const updated = state.tables.find((t) => t.name === state.activeTable.name);
        if (updated) {
          state.activeTable = updated;
          await loadRows();
        } else {
          state.activeTable = null;
          $("table-view").classList.add("hidden");
          $("table-empty-state").classList.remove("hidden");
        }
      }
    } catch (err) {
      $("table-list").innerHTML = `<div class="empty-hint">${escapeHTML(err.message)}</div>`;
    }
  }

  function renderTableList() {
    const list = $("table-list");
    if (!state.tables.length) {
      list.innerHTML = `<div class="empty-hint">No tables created yet.</div>`;
      return;
    }
    list.innerHTML = "";
    for (const tbl of state.tables) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "list-item" + (state.activeTable && state.activeTable.name === tbl.name ? " active" : "");
      const isSys = tbl.name.startsWith("_");
      btn.innerHTML = `<span>${escapeHTML(tbl.name)}</span><span class="sub-tag">${isSys ? "sys" : "v" + (tbl.version || 1)}</span>`;
      btn.addEventListener("click", () => selectTable(tbl));
      list.appendChild(btn);
    }
  }

  async function selectTable(tbl) {
    state.activeTable = tbl;
    state.page = 0;
    renderTableList();

    $("table-empty-state").classList.add("hidden");
    $("table-view").classList.remove("hidden");
    $("active-table-name").textContent = tbl.name;
    $("active-table-meta").textContent =
      `v${tbl.version || 1} · ${tbl.strict ? "strict" : "flexible"} · ACL(read:${tbl.acl?.public_read ? "public" : "service"}, write:${tbl.acl?.public_write ? "public" : "service"})`;

    // Populate filter & order dropdowns
    const filterCol = $("filter-col");
    const orderCol = $("order-col");
    filterCol.innerHTML = "";
    orderCol.innerHTML = `<option value="">Order: default</option>`;
    for (const col of tbl.columns || []) {
      const opt1 = document.createElement("option");
      opt1.value = col.name;
      opt1.textContent = col.name;
      filterCol.appendChild(opt1);

      const opt2 = document.createElement("option");
      opt2.value = col.name;
      opt2.textContent = col.name;
      orderCol.appendChild(opt2);
    }
    $("filter-val").value = "";
    renderSchemaDrawer();
    await loadRows();
  }

  function renderSchemaDrawer() {
    const tbl = state.activeTable;
    if (!tbl) return;
    const rows = (tbl.columns || []).map((c) => `
      <tr>
        <td class="mono">${escapeHTML(c.name)}</td>
        <td class="mono">${escapeHTML(c.type)}</td>
        <td>${c.primary_key ? '<span class="badge badge-ok">PK</span>' : ""}
            ${c.not_null ? '<span class="badge badge-muted">NOT NULL</span>' : ""}
            ${c.unique ? '<span class="badge badge-info">UNIQUE</span>' : ""}
            ${c.index ? '<span class="badge badge-warn">IDX</span>' : ""}</td>
        <td class="mono">${c.default !== undefined && c.default !== null ? escapeHTML(String(c.default)) : "—"}</td>
        <td class="mono">${c.references ? escapeHTML(c.references) : "—"}</td>
      </tr>
    `).join("");

    $("schema-details").innerHTML = `
      <table class="data-table">
        <thead><tr><th>Column</th><th>Type</th><th>Constraints</th><th>Default</th><th>References</th></tr></thead>
        <tbody>${rows}</tbody>
      </table>
    `;
  }

  async function loadRows() {
    const tbl = state.activeTable;
    if (!tbl) return;
    const params = new URLSearchParams();
    state.limit = Math.max(1, parseInt($("limit-input").value, 10) || 50);
    params.set("limit", String(state.limit));
    params.set("offset", String(state.page * state.limit));

    const fVal = $("filter-val").value.trim();
    const fCol = $("filter-col").value;
    const fOp = $("filter-op").value;
    if (fCol && fVal !== "") {
      if (fOp === "in" && !fVal.startsWith("(")) {
        params.set(fCol, `in.(${fVal})`);
      } else {
        params.set(fCol, `${fOp}.${fVal}`);
      }
    }

    const oCol = $("order-col").value;
    if (oCol) {
      params.set("order", `${oCol}.${$("order-dir").value}`);
    }

    try {
      const { res, data } = await apiFetch(`/rest/v1/${encodeURIComponent(tbl.name)}?${params.toString()}`, {
        headers: { Prefer: "count=exact" },
      });
      state.rows = Array.isArray(data) ? data : [];
      state.totalRows = parseInt(res.headers.get("X-Total-Count") || String(state.rows.length), 10);
      renderDataGrid();
    } catch (err) {
      toast("Query failed: " + err.message, true);
    }
  }

  function renderDataGrid() {
    const tbl = state.activeTable;
    if (!tbl) return;
    const cols = (tbl.columns || []).map((c) => c.name);
    // Include dynamic columns for non-strict tables
    for (const r of state.rows) {
      for (const k of Object.keys(r)) {
        if (!cols.includes(k)) cols.push(k);
      }
    }
    const pkCol = (tbl.columns || []).find((c) => c.primary_key)?.name;

    $("data-grid-head").innerHTML = `<tr>${cols.map((c) => `<th>${escapeHTML(c)}${c === pkCol ? " 🔑" : ""}</th>`).join("")}<th>Actions</th></tr>`;

    const tbody = $("data-grid-body");
    tbody.innerHTML = "";
    if (!state.rows.length) {
      tbody.innerHTML = `<tr><td colspan="${cols.length + 1}" class="empty-hint">No matching rows.</td></tr>`;
    } else {
      for (const row of state.rows) {
        const tr = document.createElement("tr");
        for (const c of cols) {
          const td = document.createElement("td");
          const val = row[c];
          if (val === null || val === undefined) {
            td.innerHTML = `<span class="cell-null">NULL</span>`;
          } else if (typeof val === "object") {
            td.className = "mono";
            td.textContent = JSON.stringify(val);
            td.title = td.textContent;
          } else {
            td.className = "mono";
            td.textContent = String(val);
            td.title = td.textContent;
          }
          tr.appendChild(td);
        }

        const actTd = document.createElement("td");
        const editBtn = document.createElement("button");
        editBtn.className = "btn btn-ghost btn-sm";
        editBtn.textContent = "Edit";
        editBtn.addEventListener("click", () => openRowModal("edit", row));

        const delBtn = document.createElement("button");
        delBtn.className = "btn btn-ghost btn-sm";
        delBtn.style.color = "var(--danger)";
        delBtn.textContent = "Delete";
        delBtn.addEventListener("click", () => deleteRow(row, pkCol));

        actTd.appendChild(editBtn);
        actTd.appendChild(delBtn);
        tr.appendChild(actTd);
        tbody.appendChild(tr);
      }
    }

    const totalPages = Math.max(1, Math.ceil(state.totalRows / state.limit));
    $("row-count-label").textContent = `Showing ${state.rows.length} of ${state.totalRows} rows`;
    $("page-label").textContent = `Page ${state.page + 1} / ${totalPages}`;
    $("prev-page-btn").disabled = state.page === 0;
    $("next-page-btn").disabled = (state.page + 1) >= totalPages;
  }

  async function deleteRow(row, pkCol) {
    if (!pkCol || row[pkCol] === undefined) {
      toast("Cannot delete row without primary key value", true);
      return;
    }
    if (!confirm(`Delete row where ${pkCol} = ${row[pkCol]}?`)) return;
    try {
      const qs = new URLSearchParams({ [pkCol]: `eq.${row[pkCol]}` });
      await apiFetch(`/rest/v1/${encodeURIComponent(state.activeTable.name)}?${qs.toString()}`, { method: "DELETE" });
      toast("Row deleted");
      await loadRows();
    } catch (err) {
      toast("Delete failed: " + err.message, true);
    }
  }

  function openRowModal(mode, row = null) {
    const tbl = state.activeTable;
    if (!tbl) return;
    state.rowModalMode = mode;
    state.editingRow = row;
    $("modal-row-title").textContent = mode === "edit" ? `Edit Row (${tbl.name})` : `Insert Row (${tbl.name})`;
    $("row-json-mode").checked = false;
    $("row-form-fields").classList.remove("hidden");
    $("row-json-wrap").classList.add("hidden");

    const fields = $("row-form-fields");
    fields.innerHTML = "";
    for (const col of tbl.columns || []) {
      const wrap = document.createElement("div");
      wrap.className = "form-field";
      const val = row ? row[col.name] : "";
      const isPK = col.primary_key;
      const placeholder = col.default !== undefined && col.default !== null
        ? `default: ${col.default}`
        : col.type;
      const disabled = mode === "edit" && isPK ? "disabled" : "";
      const displayVal = val === null || val === undefined
        ? ""
        : (typeof val === "object" ? JSON.stringify(val) : String(val));

      wrap.innerHTML = `
        <label>${escapeHTML(col.name)} <span class="meta-text">(${escapeHTML(col.type)}${isPK ? ", PK" : ""}${col.not_null ? ", NOT NULL" : ""})</span></label>
        <input type="text" data-col="${escapeHTML(col.name)}" data-type="${escapeHTML(col.type)}" value="${escapeHTML(displayVal)}" placeholder="${escapeHTML(placeholder)}" ${disabled}>
      `;
      fields.appendChild(wrap);
    }

    $("row-json-input").value = row ? JSON.stringify(row, null, 2) : "{\n  \n}";
    $("modal-row").classList.remove("hidden");
  }

  function coerceFormInput(type, raw) {
    if (type === "int" || type === "serial") return parseInt(raw, 10);
    if (type === "float") return parseFloat(raw);
    if (type === "bool") return raw === "true" || raw === "1";
    if (type === "json") return JSON.parse(raw);
    return raw;
  }

  function initTableEditorEvents() {
    $("filter-form").addEventListener("submit", (e) => {
      e.preventDefault();
      state.page = 0;
      loadRows();
    });
    $("clear-filter-btn").addEventListener("click", () => {
      $("filter-val").value = "";
      $("order-col").value = "";
      state.page = 0;
      loadRows();
    });
    $("refresh-rows-btn").addEventListener("click", () => loadRows());
    $("prev-page-btn").addEventListener("click", () => {
      if (state.page > 0) {
        state.page--;
        loadRows();
      }
    });
    $("next-page-btn").addEventListener("click", () => {
      state.page++;
      loadRows();
    });
    $("toggle-schema-btn").addEventListener("click", () => {
      $("schema-drawer").classList.toggle("hidden");
    });
    $("close-schema-btn").addEventListener("click", () => {
      $("schema-drawer").classList.add("hidden");
    });

    $("add-column-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      if (!state.activeTable) return;
      const col = {
        name: $("add-col-name").value.trim(),
        type: $("add-col-type").value,
        index: $("add-col-index").checked,
      };
      const def = $("add-col-default").value.trim();
      if (def !== "") col.default = def;
      try {
        await apiFetch(`/admin/v1/tables/${encodeURIComponent(state.activeTable.name)}`, {
          method: "PATCH",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ add_columns: [col] }),
        });
        $("add-col-name").value = "";
        $("add-col-default").value = "";
        $("add-col-index").checked = false;
        toast(`Added column ${col.name}`);
        await loadTables();
        renderSchemaDrawer();
      } catch (err) {
        toast("Alter table failed: " + err.message, true);
      }
    });

    $("drop-table-btn").addEventListener("click", async () => {
      if (!state.activeTable) return;
      const name = state.activeTable.name;
      if (!confirm(`Permanently drop table "${name}" and all its rows?`)) return;
      try {
        await apiFetch(`/admin/v1/tables/${encodeURIComponent(name)}`, { method: "DELETE" });
        toast(`Dropped table ${name}`);
        state.activeTable = null;
        await loadTables();
        await loadStats();
      } catch (err) {
        toast("Drop table failed: " + err.message, true);
      }
    });

    $("insert-row-btn").addEventListener("click", () => openRowModal("insert"));
    $("row-json-mode").addEventListener("change", (e) => {
      const jsonMode = e.target.checked;
      $("row-form-fields").classList.toggle("hidden", jsonMode);
      $("row-json-wrap").classList.toggle("hidden", !jsonMode);
    });

    $("row-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const tbl = state.activeTable;
      if (!tbl) return;
      let payload;
      try {
        if ($("row-json-mode").checked) {
          payload = JSON.parse($("row-json-input").value);
        } else {
          payload = {};
          $("row-form-fields").querySelectorAll("input[data-col]").forEach((inp) => {
            if (inp.disabled) return;
            const raw = inp.value;
            if (raw === "") return;
            payload[inp.dataset.col] = coerceFormInput(inp.dataset.type, raw);
          });
        }
      } catch (err) {
        toast("Invalid input: " + err.message, true);
        return;
      }

      try {
        if (state.rowModalMode === "insert") {
          await apiFetch(`/rest/v1/${encodeURIComponent(tbl.name)}`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(payload),
          });
          toast("Row inserted");
        } else {
          const pkCol = (tbl.columns || []).find((c) => c.primary_key)?.name;
          const pkVal = state.editingRow[pkCol];
          const qs = new URLSearchParams({ [pkCol]: `eq.${pkVal}` });
          await apiFetch(`/rest/v1/${encodeURIComponent(tbl.name)}?${qs.toString()}`, {
            method: "PATCH",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(payload),
          });
          toast("Row updated");
        }
        $("modal-row").classList.add("hidden");
        await loadRows();
      } catch (err) {
        toast("Save failed: " + err.message, true);
      }
    });

    // New Table Modal
    const openNewTable = () => {
      $("nt-name").value = "";
      $("col-builder-rows").innerHTML = "";
      addBuilderColRow({ name: "id", type: "serial", pk: true, notNull: true });
      addBuilderColRow({ name: "name", type: "string", notNull: true });
      addBuilderColRow({ name: "created_at", type: "timestamp", def: "now" });
      $("modal-new-table").classList.remove("hidden");
    };
    $("new-table-btn").addEventListener("click", openNewTable);
    $("empty-new-table-btn").addEventListener("click", openNewTable);
    $("add-builder-col-btn").addEventListener("click", () => addBuilderColRow({}));

    $("new-table-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const columns = [];
      $("col-builder-rows").querySelectorAll(".col-builder-row").forEach((row) => {
        const name = row.querySelector(".cb-name").value.trim();
        if (!name) return;
        const col = {
          name,
          type: row.querySelector(".cb-type").value,
          primary_key: row.querySelector(".cb-pk").checked,
          not_null: row.querySelector(".cb-nn").checked,
          unique: row.querySelector(".cb-uq").checked,
          index: row.querySelector(".cb-idx").checked,
        };
        const def = row.querySelector(".cb-def").value.trim();
        if (def !== "") col.default = def;
        const ref = row.querySelector(".cb-ref").value.trim();
        if (ref !== "") col.references = ref;
        columns.push(col);
      });

      const schema = {
        name: $("nt-name").value.trim(),
        strict: $("nt-strict").checked,
        acl: {
          public_read: $("nt-public-read").checked,
          public_write: $("nt-public-write").checked,
        },
        columns,
      };
      try {
        const { data } = await apiFetch("/admin/v1/tables", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(schema),
        });
        $("modal-new-table").classList.add("hidden");
        toast(`Created table ${data.name}`);
        await loadTables();
        await loadStats();
        const found = state.tables.find((t) => t.name === data.name);
        if (found) selectTable(found);
      } catch (err) {
        toast("Create table failed: " + err.message, true);
      }
    });
  }

  function addBuilderColRow(init = {}) {
    const row = document.createElement("div");
    row.className = "col-builder-row";
    const types = ["string", "int", "float", "bool", "uuid", "serial", "timestamp", "json"];
    row.innerHTML = `
      <input class="cb-name" type="text" placeholder="column_name" value="${escapeHTML(init.name || "")}" required>
      <select class="cb-type">${types.map((t) => `<option value="${t}" ${init.type === t ? "selected" : ""}>${t}</option>`).join("")}</select>
      <input class="cb-def" type="text" placeholder="default (now/uuidv7)" value="${escapeHTML(init.def || "")}">
      <input class="cb-ref" type="text" placeholder="ref (tbl.col)" value="${escapeHTML(init.ref || "")}">
      <label class="check-inline" title="Primary Key"><input class="cb-pk" type="checkbox" ${init.pk ? "checked" : ""}> PK</label>
      <label class="check-inline" title="Not Null"><input class="cb-nn" type="checkbox" ${init.notNull ? "checked" : ""}> NN</label>
      <label class="check-inline" title="Unique"><input class="cb-uq" type="checkbox" ${init.unique ? "checked" : ""}> UQ</label>
      <label class="check-inline" title="Index"><input class="cb-idx" type="checkbox" ${init.index ? "checked" : ""}> IDX</label>
      <button type="button" class="btn btn-ghost btn-sm cb-remove" title="Remove">&times;</button>
    `;
    row.querySelector(".cb-remove").addEventListener("click", () => row.remove());
    $("col-builder-rows").appendChild(row);
  }

  // --- STORAGE ---

  async function loadBuckets() {
    try {
      const { data } = await apiFetch("/storage/v1/bucket");
      state.buckets = Array.isArray(data) ? data : [];
      renderBucketList();
    } catch (err) {
      $("bucket-list").innerHTML = `<div class="empty-hint">${escapeHTML(err.message)}</div>`;
    }
  }

  function renderBucketList() {
    const list = $("bucket-list");
    if (!state.buckets.length) {
      list.innerHTML = `<div class="empty-hint">No buckets created yet.</div>`;
      return;
    }
    list.innerHTML = "";
    for (const b of state.buckets) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "list-item" + (state.activeBucket && state.activeBucket.name === b.name ? " active" : "");
      btn.innerHTML = `<span>${escapeHTML(b.name)}</span><span class="sub-tag">${b.public ? "public" : "private"}</span>`;
      btn.addEventListener("click", () => selectBucket(b));
      list.appendChild(btn);
    }
  }

  async function selectBucket(b) {
    state.activeBucket = b;
    renderBucketList();
    $("storage-empty-state").classList.add("hidden");
    $("bucket-view").classList.remove("hidden");
    $("active-bucket-name").textContent = b.name;
    const badge = $("active-bucket-badge");
    badge.textContent = b.public ? "public" : "private";
    badge.className = "badge " + (b.public ? "badge-ok" : "badge-warn");
    await loadObjects();
  }

  async function loadObjects() {
    if (!state.activeBucket) return;
    const prefix = $("object-prefix-input").value.trim();
    const qs = prefix ? `?prefix=${encodeURIComponent(prefix)}` : "";
    try {
      const { data } = await apiFetch(`/storage/v1/object/list/${encodeURIComponent(state.activeBucket.name)}${qs}`);
      state.objects = Array.isArray(data) ? data : [];
      renderObjects();
    } catch (err) {
      toast("List objects failed: " + err.message, true);
    }
  }

  function renderObjects() {
    const tbody = $("objects-tbody");
    tbody.innerHTML = "";
    if (!state.objects.length) {
      tbody.innerHTML = `<tr><td colspan="5" class="empty-hint">Bucket is empty.</td></tr>`;
      return;
    }
    for (const obj of state.objects) {
      const tr = document.createElement("tr");
      const dlURL = `/storage/v1/object/${encodeURIComponent(obj.bucket)}/${obj.path.split("/").map(encodeURIComponent).join("/")}` +
        (!state.activeBucket.public && state.apiKey ? `?apikey=${encodeURIComponent(state.apiKey)}` : "");

      tr.innerHTML = `
        <td class="mono">${escapeHTML(obj.path)}</td>
        <td class="mono">${escapeHTML(obj.content_type || "application/octet-stream")}</td>
        <td class="mono">${formatBytes(obj.size || 0)}</td>
        <td class="mono" title="${escapeHTML(obj.sha256 || "")}">${escapeHTML((obj.sha256 || "").slice(0, 12))}…</td>
        <td>
          <a class="link" href="${dlURL}" target="_blank" rel="noopener">Download</a>
          &nbsp;
          <button class="btn btn-ghost btn-sm obj-del" style="color:var(--danger)" type="button">Delete</button>
        </td>
      `;
      tr.querySelector(".obj-del").addEventListener("click", async () => {
        if (!confirm(`Delete ${obj.id}?`)) return;
        try {
          await apiFetch(`/storage/v1/object/${encodeURIComponent(obj.bucket)}/${obj.path.split("/").map(encodeURIComponent).join("/")}`, {
            method: "DELETE",
          });
          toast(`Deleted ${obj.path}`);
          await loadObjects();
        } catch (err) {
          toast("Delete failed: " + err.message, true);
        }
      });
      tbody.appendChild(tr);
    }
  }

  async function uploadFile(file) {
    if (!state.activeBucket || !file) return;
    let prefix = $("upload-path-prefix").value.trim().replace(/^\/+/, "");
    if (prefix && !prefix.endsWith("/")) prefix += "/";
    const fullPath = prefix + file.name;

    const form = new FormData();
    form.append("file", file);
    try {
      const res = await fetch(
        `/storage/v1/object/${encodeURIComponent(state.activeBucket.name)}/${fullPath.split("/").map(encodeURIComponent).join("/")}`,
        { method: "POST", headers: authHeaders(), body: form }
      );
      if (!res.ok) {
        const errBody = await res.json().catch(() => ({}));
        throw new Error(errBody.error || `HTTP ${res.status}`);
      }
      toast(`Uploaded ${fullPath}`);
      await loadObjects();
    } catch (err) {
      toast("Upload failed: " + err.message, true);
    }
  }

  function initStorageEvents() {
    const openNewBucket = () => {
      $("nb-name").value = "";
      $("nb-public").checked = true;
      $("modal-new-bucket").classList.remove("hidden");
    };
    $("new-bucket-btn").addEventListener("click", openNewBucket);
    $("empty-new-bucket-btn").addEventListener("click", openNewBucket);

    $("new-bucket-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      try {
        const { data } = await apiFetch("/storage/v1/bucket", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            name: $("nb-name").value.trim(),
            public: $("nb-public").checked,
          }),
        });
        $("modal-new-bucket").classList.add("hidden");
        toast(`Created bucket ${data.name}`);
        await loadBuckets();
        selectBucket(data);
      } catch (err) {
        toast("Create bucket failed: " + err.message, true);
      }
    });

    $("delete-bucket-btn").addEventListener("click", async () => {
      if (!state.activeBucket) return;
      const name = state.activeBucket.name;
      if (!confirm(`Delete bucket "${name}" and all objects inside it?`)) return;
      try {
        await apiFetch(`/storage/v1/bucket/${encodeURIComponent(name)}`, { method: "DELETE" });
        toast(`Deleted bucket ${name}`);
        state.activeBucket = null;
        $("bucket-view").classList.add("hidden");
        $("storage-empty-state").classList.remove("hidden");
        await loadBuckets();
      } catch (err) {
        toast("Delete bucket failed: " + err.message, true);
      }
    });

    $("refresh-objects-btn").addEventListener("click", () => loadObjects());
    $("object-prefix-input").addEventListener("keydown", (e) => {
      if (e.key === "Enter") loadObjects();
    });

    $("file-upload-input").addEventListener("change", (e) => {
      if (e.target.files[0]) {
        uploadFile(e.target.files[0]);
        e.target.value = "";
      }
    });

    const dz = $("drop-zone");
    dz.addEventListener("dragover", (e) => {
      e.preventDefault();
      dz.classList.add("dragover");
    });
    dz.addEventListener("dragleave", () => dz.classList.remove("dragover"));
    dz.addEventListener("drop", (e) => {
      e.preventDefault();
      dz.classList.remove("dragover");
      if (e.dataTransfer.files[0]) uploadFile(e.dataTransfer.files[0]);
    });
  }

  // --- REALTIME ---

  function populateRealtimeTables() {
    const sel = $("rt-table-select");
    const prev = sel.value;
    sel.innerHTML = `<option value="*">* (All Tables)</option>`;
    for (const t of state.tables) {
      const opt = document.createElement("option");
      opt.value = t.name;
      opt.textContent = t.name;
      sel.appendChild(opt);
    }
    if ([...sel.options].some((o) => o.value === prev)) sel.value = prev;
  }

  function disconnectSSE() {
    if (state.sse) {
      state.sse.close();
      state.sse = null;
    }
    $("rt-status-badge").textContent = "Disconnected";
    $("rt-status-badge").className = "badge badge-muted";
    $("rt-toggle-btn").textContent = "Connect";
  }

  function connectSSE() {
    disconnectSSE();
    const table = $("rt-table-select").value || "*";
    const qs = new URLSearchParams({ table });
    if (state.apiKey) qs.set("apikey", state.apiKey);

    const es = new EventSource(`/realtime/v1/sse?${qs.toString()}`);
    state.sse = es;
    $("rt-status-badge").textContent = "Connecting…";
    $("rt-status-badge").className = "badge badge-warn";
    $("rt-toggle-btn").textContent = "Disconnect";

    es.addEventListener("connected", (e) => {
      $("rt-status-badge").textContent = `Connected (${table})`;
      $("rt-status-badge").className = "badge badge-ok";
      appendRealtimeBanner(`Subscribed to ${table}`, e.data);
    });

    es.onmessage = (e) => {
      try {
        const ev = JSON.parse(e.data);
        appendRealtimeEvent(ev);
      } catch {
        appendRealtimeBanner("RAW", e.data);
      }
    };

    es.onerror = () => {
      $("rt-status-badge").textContent = "Error / Reconnecting";
      $("rt-status-badge").className = "badge badge-danger";
    };
  }

  function appendRealtimeBanner(label, detail) {
    const feed = $("rt-feed");
    if (feed.querySelector(".empty-hint")) feed.innerHTML = "";
    const card = document.createElement("div");
    card.className = "rt-card";
    card.innerHTML = `<div class="rt-card-head"><span class="badge badge-info">${escapeHTML(label)}</span><span class="meta-text">${escapeHTML(detail || "")}</span></div>`;
    feed.prepend(card);
  }

  function appendRealtimeEvent(ev) {
    const feed = $("rt-feed");
    if (feed.querySelector(".empty-hint")) feed.innerHTML = "";
    const opClass = ev.op === "INSERT" ? "badge-ok" : ev.op === "UPDATE" ? "badge-warn" : "badge-danger";
    const ts = ev.timestamp ? new Date(ev.timestamp).toLocaleTimeString() : new Date().toLocaleTimeString();
    const body = {};
    if (ev.record) body.record = ev.record;
    if (ev.old_record) body.old_record = ev.old_record;

    const card = document.createElement("div");
    card.className = "rt-card";
    card.innerHTML = `
      <div class="rt-card-head">
        <div>
          <span class="badge ${opClass}">${escapeHTML(ev.op || "EVENT")}</span>
          <strong>${escapeHTML(ev.table || "")}</strong>
          <span class="meta-text">id=${escapeHTML(ev.id || "")} · v${ev.version || 0}</span>
        </div>
        <span class="meta-text">${escapeHTML(ts)}</span>
      </div>
      <pre>${escapeHTML(JSON.stringify(body, null, 2))}</pre>
    `;
    feed.prepend(card);
    while (feed.children.length > 200) feed.lastElementChild.remove();
  }

  function initRealtimeEvents() {
    $("rt-toggle-btn").addEventListener("click", () => {
      if (state.sse) disconnectSSE();
      else connectSSE();
    });
    $("rt-clear-btn").addEventListener("click", () => {
      $("rt-feed").innerHTML = `<div class="empty-hint">Event feed cleared.</div>`;
    });
  }

  // --- BOT POOL & ENGINE ---

  async function loadStats() {
    try {
      const { data } = await apiFetch("/admin/v1/stats");
      state.stats = data;
      renderStats();
    } catch {
      // Non-service keys cannot view /admin/v1/stats
    }
  }

  function renderStats() {
    const s = state.stats;
    if (!s) return;
    const bots = s.bots || [];
    const tables = s.tables || [];
    const healthyBots = bots.filter((b) => b.healthy).length;

    $("stats-pill").textContent = `${tables.length} tables · ${healthyBots}/${bots.length} bots · ckpt #${s.checkpoint_seq || 0}${s.fenced ? " · FENCED" : ""}`;
    $("engine-updated-at").textContent = "Updated " + new Date().toLocaleTimeString();

    const fencedBadge = $("fenced-badge");
    if (fencedBadge) {
      fencedBadge.classList.toggle("hidden", !s.fenced);
    }

    const lastCkpt = s.last_checkpoint && !String(s.last_checkpoint).startsWith("0001")
      ? new Date(s.last_checkpoint).toLocaleTimeString()
      : "never";

    const encLabel = s.encryption_enabled
      ? `AES-256-GCM${s.primary_key_id ? ` (${s.primary_key_id})` : ""}`
      : "Off";

    const kpis = [
      ["Transport", s.transport_name || "—"],
      ["Encryption", encLabel],
      ["Status", s.fenced ? "FENCED" : "Active"],
      ["Epoch", s.epoch ?? 0],
      ["Checkpoint Seq", s.checkpoint_seq ?? 0],
      ["Last Checkpoint", lastCkpt],
      ["Safe Scan From", s.safe_scan_from ?? 0],
      ["Pending Outbox", s.pending_outbox ?? 0],
      ["Outbox Bytes", formatBytes(s.pending_outbox_bytes || 0)],
      ["Pending Deletes", s.pending_deletes ?? 0],
      ["Max Blob", formatBytes(s.max_blob_bytes || 0)],
    ];
    $("kpi-grid").innerHTML = kpis.map(([k, v]) => `
      <div class="kpi-card">
        <div class="kpi-label">${escapeHTML(k)}</div>
        <div class="kpi-value">${k === "Status" && s.fenced ? '<span class="badge badge-danger">FENCED</span>' : escapeHTML(String(v))}</div>
      </div>
    `).join("");

    $("bots-tbody").innerHTML = bots.length
      ? bots.map((b) => `
          <tr>
            <td class="mono">${escapeHTML(String(b.bot_id))}</td>
            <td class="mono">@${escapeHTML(b.username || "bot")}</td>
            <td><span class="badge ${b.healthy ? "badge-ok" : "badge-danger"}">${b.healthy ? "Healthy" : "Quarantined"}</span></td>
            <td class="mono">${b.total_requests || 0}</td>
            <td class="mono">${b.rate_limit_hits || 0}</td>
            <td class="mono">${b.errors || 0}</td>
          </tr>
        `).join("")
      : `<tr><td colspan="6" class="empty-hint">No bots reported.</td></tr>`;

    $("engine-tables-tbody").innerHTML = tables.length
      ? tables.map((t) => `
          <tr>
            <td class="mono">${escapeHTML(t.name)}</td>
            <td class="mono">${t.topic_id || 0}</td>
            <td class="mono">${t.row_count || 0}</td>
            <td class="mono">v${t.schema_version || 1}</td>
            <td class="mono">${t.dirty_ver || 0}</td>
            <td class="mono">${t.indexes || 0}</td>
          </tr>
        `).join("")
      : `<tr><td colspan="6" class="empty-hint">No tables loaded.</td></tr>`;
  }

  function initEngineEvents() {
    $("engine-refresh-btn").addEventListener("click", () => loadStats());
    $("engine-autorefresh").addEventListener("change", (e) => {
      if (state.autoRefreshTimer) {
        clearInterval(state.autoRefreshTimer);
        state.autoRefreshTimer = null;
      }
      if (e.target.checked) {
        state.autoRefreshTimer = setInterval(loadStats, 5000);
      }
    });
  }

  // --- Boot ---

  document.addEventListener("DOMContentLoaded", () => {
    initTopbar();
    initTableEditorEvents();
    initStorageEvents();
    initRealtimeEvents();
    initEngineEvents();
    refreshAll();
  });
})();
