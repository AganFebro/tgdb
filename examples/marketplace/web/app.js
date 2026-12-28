let currentUser = null;
let currentView = "store";

const $ = (sel) => document.querySelector(sel);
const $$ = (sel) => Array.from(document.querySelectorAll(sel));

function fmtUSD(cents) {
  const n = Number(cents || 0) / 100;
  return "$" + n.toFixed(2);
}

function esc(s) {
  return String(s ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

let toastTimer;
function toast(msg, kind = "ok") {
  const el = $("#toast");
  el.textContent = msg;
  el.className = "toast " + kind;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => el.classList.add("hidden"), 3800);
}

async function api(path, opts = {}) {
  const res = await fetch(path, opts);
  const ct = res.headers.get("Content-Type") || "";
  const data = ct.includes("application/json") ? await res.json() : await res.text();
  if (!res.ok) {
    const err = new Error(data?.error || `HTTP ${res.status}`);
    err.status = res.status;
    err.data = data;
    throw err;
  }
  return data;
}

// --- Navigation & Auth UI ---

function switchView(view) {
  if ((view === "wallet" || view === "profile") && !currentUser) {
    openAuthModal("login");
    return;
  }
  if (view === "admin" && (!currentUser || currentUser.role !== "admin")) {
    toast("Admin access required", "err");
    return;
  }
  currentView = view;
  $$(".view").forEach((v) => v.classList.add("hidden"));
  $(`#view-${view}`).classList.remove("hidden");
  $$(".nav-btn").forEach((b) => b.classList.toggle("active", b.dataset.view === view));

  if (view === "store") loadProducts();
  if (view === "wallet") loadWalletAndOrders();
  if (view === "profile") renderProfile();
  if (view === "admin") loadAdminDashboard();
}

function renderNavbar() {
  $$(".auth-only").forEach((el) => el.classList.toggle("hidden", !currentUser));
  $$(".admin-only").forEach((el) => el.classList.toggle("hidden", !(currentUser && currentUser.role === "admin")));

  const right = $("#nav-right");
  if (!currentUser) {
    right.innerHTML = `
      <button class="btn btn-ghost" onclick="openAuthModal('login')">Sign In</button>
      <button class="btn btn-primary" onclick="openAuthModal('register')">Register</button>
    `;
    return;
  }

  const initial = esc((currentUser.name || currentUser.email || "?")[0].toUpperCase());
  const avatarHtml = currentUser.avatar_url
    ? `<img class="avatar-sm" src="${esc(currentUser.avatar_url)}" alt="" />`
    : `<span class="avatar-sm">${initial}</span>`;

  right.innerHTML = `
    <button class="wallet-pill" onclick="switchView('wallet')" title="Deposit funds">
      <span>${fmtUSD(currentUser.balance_cents)}</span>
      <span style="font-size:0.75rem;opacity:0.8">+ Top up</span>
    </button>
    <div class="user-chip" onclick="switchView('profile')">
      ${avatarHtml}
      <span>${esc(currentUser.name)}</span>
    </div>
    <button class="btn btn-ghost btn-sm" onclick="logout()">Logout</button>
  `;
}

function openAuthModal(tab = "login") {
  $("#auth-modal").classList.remove("hidden");
  setAuthTab(tab);
}
function closeAuthModal() {
  $("#auth-modal").classList.add("hidden");
}
function setAuthTab(tab) {
  $("#tab-login").classList.toggle("active", tab === "login");
  $("#tab-register").classList.toggle("active", tab === "register");
  $("#login-form").classList.toggle("hidden", tab !== "login");
  $("#register-form").classList.toggle("hidden", tab !== "register");
}
function fillAdminDemo() {
  $("#login-email").value = "admin@tgdb.market";
  $("#login-password").value = "admin123";
}

async function refreshMe() {
  try {
    const res = await api("/api/me");
    currentUser = res.user;
  } catch {
    currentUser = null;
  }
  renderNavbar();
}

async function logout() {
  await api("/api/auth/logout", { method: "POST" });
  currentUser = null;
  renderNavbar();
  switchView("store");
  toast("Signed out");
}

// --- Storefront ---

async function loadProducts() {
  const q = $("#search-input").value.trim();
  const cat = $("#category-filter").value;
  const qs = new URLSearchParams();
  if (q) qs.set("q", q);
  if (cat && cat !== "All") qs.set("category", cat);

  const grid = $("#products-grid");
  grid.innerHTML = `<p class="muted">Loading catalog from Telegram...</p>`;
  try {
    const products = await api("/api/products?" + qs.toString());
    if (!products.length) {
      grid.innerHTML = `<div class="card"><p class="muted">No products found.</p></div>`;
      return;
    }
    grid.innerHTML = products.map((p) => {
      const outOfStock = Number(p.stock) <= 0;
      const stockBadge = outOfStock
        ? `<span class="badge badge-red">Out of stock</span>`
        : `<span class="badge badge-green">${p.stock} in stock</span>`;
      return `
        <article class="product-card">
          <img class="product-img" src="${esc(p.image_url)}" alt="${esc(p.title)}" />
          <div class="product-body">
            <div class="product-meta">
              <span class="badge">${esc(p.category)}</span>
              ${stockBadge}
            </div>
            <h3 class="product-title">${esc(p.title)}</h3>
            <p class="product-desc">${esc(p.description || "Listed on TGDB Marketplace.")}</p>
            <div class="product-footer">
              <span class="price">${fmtUSD(p.price_cents)}</span>
              <div class="buy-group">
                <input class="qty-input" type="number" min="1" max="${Math.max(1, p.stock)}" value="1" id="qty-${p.id}" ${outOfStock ? "disabled" : ""} />
                <button class="btn btn-primary btn-sm" onclick="buyProduct(${p.id})" ${outOfStock ? "disabled" : ""}>Buy</button>
              </div>
            </div>
          </div>
        </article>
      `;
    }).join("");
  } catch (err) {
    grid.innerHTML = `<div class="card"><p class="muted">Failed to load products: ${esc(err.message)}</p></div>`;
  }
}

async function buyProduct(productId) {
  if (!currentUser) {
    openAuthModal("register");
    toast("Create a buyer account (or sign in) to purchase!", "err");
    return;
  }
  const qty = parseInt($(`#qty-${productId}`)?.value || "1", 10);
  try {
    const res = await api("/api/orders", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ product_id: productId, quantity: qty }),
    });
    currentUser = res.user;
    renderNavbar();
    toast(`Purchased ${qty}x ${res.order.product_title} for ${fmtUSD(res.order.total_cents)}!`);
    loadProducts();
  } catch (err) {
    if (err.status === 402) {
      toast(err.message, "err");
      switchView("wallet");
      return;
    }
    toast(err.message, "err");
  }
}

// --- Wallet & Orders ---

async function loadWalletAndOrders() {
  await refreshMe();
  $("#wallet-balance").textContent = fmtUSD(currentUser?.balance_cents || 0);

  const [orders, txs] = await Promise.all([
    api("/api/orders"),
    api("/api/wallet/transactions"),
  ]);

  $("#my-orders-body").innerHTML = orders.length
    ? orders.map((o) => `
      <tr>
        <td>#${o.id}</td>
        <td>${esc(o.product_title)}</td>
        <td>${o.quantity}</td>
        <td>${fmtUSD(o.total_cents)}</td>
        <td><span class="badge badge-green">${esc(o.status)}</span></td>
      </tr>
    `).join("")
    : `<tr><td colspan="5" class="muted">No orders yet. Deposit funds and grab something from the Store!</td></tr>`;

  $("#tx-body").innerHTML = txs.length
    ? txs.map((t) => {
      const amt = Number(t.amount_cents);
      const cls = amt >= 0 ? "badge-green" : "badge-red";
      const sign = amt >= 0 ? "+" : "-";
      const dt = t.created_at ? new Date(t.created_at).toLocaleString() : "";
      return `
        <tr>
          <td>#${t.id}</td>
          <td><span class="badge ${cls}">${esc(t.type)}</span></td>
          <td>${sign}${fmtUSD(Math.abs(amt))}</td>
          <td>${fmtUSD(t.balance_after_cents)}</td>
          <td>${esc(t.note)}</td>
          <td class="muted small">${esc(dt)}</td>
        </tr>
      `;
    }).join("")
    : `<tr><td colspan="6" class="muted">No wallet transactions yet.</td></tr>`;
}

async function depositCents(cents, note = "Wallet top-up") {
  try {
    const res = await api("/api/wallet/deposit", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ amount_cents: cents, note }),
    });
    currentUser = res.user;
    renderNavbar();
    toast(`Deposited ${fmtUSD(cents)}! New balance: ${fmtUSD(currentUser.balance_cents)}`);
    if (currentView === "wallet") loadWalletAndOrders();
  } catch (err) {
    toast(err.message, "err");
  }
}

// --- Profile ---

function renderProfile() {
  if (!currentUser) return;
  $("#profile-email").value = currentUser.email || "";
  $("#profile-role").value = currentUser.role || "buyer";
  $("#profile-name").value = currentUser.name || "";
  $("#profile-bio").value = currentUser.bio || "";

  const img = $("#profile-avatar-img");
  const fb = $("#profile-avatar-fallback");
  if (currentUser.avatar_url) {
    img.src = currentUser.avatar_url;
    img.classList.remove("hidden");
    fb.classList.add("hidden");
  } else {
    img.classList.add("hidden");
    fb.textContent = (currentUser.name || currentUser.email || "?")[0].toUpperCase();
    fb.classList.remove("hidden");
  }
}

// --- Admin Seller Dashboard ---

async function loadAdminDashboard() {
  try {
    const [overview, products, orders] = await Promise.all([
      api("/api/admin/overview"),
      api("/api/products?all=true"),
      api("/api/orders?scope=all"),
    ]);

    $("#admin-kpis").innerHTML = `
      <div class="kpi-card"><div class="muted small">Gross Sales</div><div class="kpi-val accent">${fmtUSD(overview.revenue_cents)}</div></div>
      <div class="kpi-card"><div class="muted small">Total Orders</div><div class="kpi-val">${overview.orders_count}</div></div>
      <div class="kpi-card"><div class="muted small">Listed Products</div><div class="kpi-val">${overview.products_count}</div></div>
      <div class="kpi-card"><div class="muted small">Registered Users</div><div class="kpi-val">${overview.users_count}</div></div>
    `;

    const st = overview.tgdb_stats || {};
    $("#admin-tgdb-meta").textContent = `Transport: ${st.transport_name || "?"} · Epoch ${st.epoch || 1} · Checkpoint #${st.checkpoint_seq || 0}`;
    $("#admin-bots").innerHTML = (st.bots || []).map((b) => `
      <div class="bot-pill">
        <span class="${b.healthy ? "dot-ok" : "dot-bad"}"></span>
        <strong>@${esc(b.username)}</strong>
        <span class="muted">${b.total_requests} reqs · ${b.rate_limit_hits} 429s</span>
      </div>
    `).join("");

    $("#admin-products-body").innerHTML = products.map((p) => `
      <tr>
        <td>#${p.id}</td>
        <td>${esc(p.title)}</td>
        <td>${fmtUSD(p.price_cents)}</td>
        <td>${p.stock}</td>
        <td>${p.active ? '<span class="badge badge-green">Active</span>' : '<span class="badge badge-warn">Archived</span>'}</td>
        <td style="white-space:nowrap;">
          <button class="btn btn-ghost btn-sm" onclick="restockProduct(${p.id}, ${Number(p.stock) + 5})">+5 Stock</button>
          <button class="btn btn-danger btn-sm" onclick="deleteProduct(${p.id})">Delete</button>
        </td>
      </tr>
    `).join("");

    $("#admin-orders-body").innerHTML = orders.length
      ? orders.map((o) => `
        <tr>
          <td>#${o.id}</td>
          <td>${esc(o.buyer_email)}</td>
          <td>${esc(o.product_title)}</td>
          <td>${o.quantity}</td>
          <td>${fmtUSD(o.total_cents)}</td>
          <td><span class="badge badge-green">${esc(o.status)}</span></td>
          <td class="muted small">${o.created_at ? esc(new Date(o.created_at).toLocaleString()) : ""}</td>
        </tr>
      `).join("")
      : `<tr><td colspan="7" class="muted">No orders placed yet.</td></tr>`;
  } catch (err) {
    toast(err.message, "err");
  }
}

async function restockProduct(id, newStock) {
  try {
    await api(`/api/admin/products/${id}`, {
      method: "PATCH",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ stock: newStock, active: true }),
    });
    toast(`Product #${id} restocked to ${newStock}`);
    loadAdminDashboard();
  } catch (err) {
    toast(err.message, "err");
  }
}

async function deleteProduct(id) {
  try {
    const res = await api(`/api/admin/products/${id}`, { method: "DELETE" });
    toast(res.archived ? `Product #${id} archived (has existing orders)` : `Product #${id} deleted`);
    loadAdminDashboard();
  } catch (err) {
    toast(err.message, "err");
  }
}

// --- Event Listeners ---

document.addEventListener("DOMContentLoaded", async () => {
  $$(".nav-btn").forEach((b) => b.addEventListener("click", () => switchView(b.dataset.view)));
  $("#search-input").addEventListener("input", () => loadProducts());
  $("#category-filter").addEventListener("change", () => loadProducts());

  $$("[data-deposit]").forEach((btn) => {
    btn.addEventListener("click", () => depositCents(parseInt(btn.dataset.deposit, 10), "Quick top-up"));
  });

  $("#deposit-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const dollars = parseFloat($("#deposit-dollars").value);
    const note = $("#deposit-note").value.trim() || "Manual deposit";
    if (!dollars || dollars <= 0) return;
    await depositCents(Math.round(dollars * 100), note);
    $("#deposit-dollars").value = "";
    $("#deposit-note").value = "";
  });

  $("#login-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const res = await api("/api/auth/login", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          email: $("#login-email").value,
          password: $("#login-password").value,
        }),
      });
      currentUser = res.user;
      closeAuthModal();
      renderNavbar();
      toast(`Welcome back, ${currentUser.name}!`);
      if (currentUser.role === "admin") switchView("admin");
    } catch (err) {
      toast(err.message, "err");
    }
  });

  $("#register-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const res = await api("/api/auth/register", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          name: $("#reg-name").value,
          email: $("#reg-email").value,
          password: $("#reg-password").value,
        }),
      });
      currentUser = res.user;
      closeAuthModal();
      renderNavbar();
      toast(`Account created! Deposit funds in Wallet to start shopping.`);
      switchView("wallet");
    } catch (err) {
      toast(err.message, "err");
    }
  });

  $("#profile-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const res = await api("/api/profile", {
        method: "PATCH",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          name: $("#profile-name").value,
          bio: $("#profile-bio").value,
        }),
      });
      currentUser = res.user;
      renderNavbar();
      renderProfile();
      toast("Profile saved to Telegram!");
    } catch (err) {
      toast(err.message, "err");
    }
  });

  $("#avatar-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const file = $("#avatar-file").files[0];
    if (!file) return;
    const fd = new FormData();
    fd.append("avatar", file);
    try {
      const res = await api("/api/profile/avatar", { method: "POST", body: fd });
      currentUser = res.user;
      renderNavbar();
      renderProfile();
      $("#avatar-file").value = "";
      toast("Avatar uploaded to Telegram #_storage!");
    } catch (err) {
      toast(err.message, "err");
    }
  });

  $("#create-product-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const form = e.target;
    const fd = new FormData();
    fd.append("title", form.title.value);
    fd.append("description", form.description.value);
    fd.append("category", form.category.value);
    fd.append("price_cents", String(Math.round(parseFloat(form.price_dollars.value) * 100)));
    fd.append("stock", form.stock.value);
    if (form.image.files[0]) {
      fd.append("image", form.image.files[0]);
    }
    try {
      const created = await api("/api/admin/products", { method: "POST", body: fd });
      form.reset();
      toast(`Listed "${created.title}" on TGDB Marketplace!`);
      loadAdminDashboard();
    } catch (err) {
      toast(err.message, "err");
    }
  });

  await refreshMe();
  await loadProducts();
});
