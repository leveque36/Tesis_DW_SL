function byId(id) {
  return document.getElementById(id);
}

function setFeedback(message, color = "#b0b6ca") {
  const feedback = byId("auth_feedback");
  if (!feedback) return;
  feedback.textContent = message;
  feedback.style.color = color;
}

function showLogin() {
  const loginPanel = byId("login_panel");
  const registerPanel = byId("register_panel");
  const tabLogin = byId("tab_login");
  const tabRegister = byId("tab_register");

  if (!loginPanel || !registerPanel || !tabLogin || !tabRegister) return;

  loginPanel.classList.remove("hidden");
  registerPanel.classList.add("hidden");

  tabLogin.classList.add("active");
  tabRegister.classList.remove("active");

  setFeedback("");
}

function showRegister() {
  const loginPanel = byId("login_panel");
  const registerPanel = byId("register_panel");
  const tabLogin = byId("tab_login");
  const tabRegister = byId("tab_register");

  if (!loginPanel || !registerPanel || !tabLogin || !tabRegister) return;

  registerPanel.classList.remove("hidden");
  loginPanel.classList.add("hidden");

  tabRegister.classList.add("active");
  tabLogin.classList.remove("active");

  setFeedback("");
}

async function parseResponse(res) {
  const text = await res.text();
  try {
    return JSON.parse(text);
  } catch {
    return { raw: text };
  }
}

async function registerUser() {
  const email = byId("reg_email")?.value.trim();
  const full_name = byId("reg_name")?.value.trim();
  const password = byId("reg_pass")?.value;

  if (!email || !full_name || !password) {
    setFeedback("Completá todos los campos para registrarte.", "#f4a2a2");
    return;
  }

  try {
    const res = await fetch("/api/auth/register", {
      method: "POST",
      headers: {
        "Content-Type": "application/json"
      },
      body: JSON.stringify({ email, full_name, password })
    });

    const data = await parseResponse(res);

    if (!res.ok) {
      setFeedback(`Error al registrar: ${JSON.stringify(data)}`, "#f4a2a2");
      return;
    }

    setFeedback("Cuenta creada correctamente. Ahora iniciá sesión.", "#b0b6ca");
    showLogin();

    if (byId("login_email")) byId("login_email").value = email;
    if (byId("login_pass")) byId("login_pass").value = password;
  } catch (err) {
    setFeedback(`Error al registrar: ${err}`, "#f4a2a2");
  }
}

async function loginUser() {
  const email = byId("login_email")?.value.trim();
  const password = byId("login_pass")?.value;

  if (!email || !password) {
    setFeedback("Ingresá email y contraseña.", "#f4a2a2");
    return;
  }

  try {
    const res = await fetch("/api/auth/login", {
      method: "POST",
      headers: {
        "Content-Type": "application/json"
      },
      body: JSON.stringify({ email, password })
    });

    const data = await parseResponse(res);

    if (!res.ok) {
      setFeedback(`Error al iniciar sesión: ${JSON.stringify(data)}`, "#f4a2a2");
      return;
    }

    if (data.access_token) {
      localStorage.setItem("token", data.access_token);
    }

    setFeedback("Login correcto. En el próximo paso conectamos el dashboard.", "#b0b6ca");
  } catch (err) {
    setFeedback(`Error al iniciar sesión: ${err}`, "#f4a2a2");
  }
}

document.addEventListener("DOMContentLoaded", () => {
  const tabLogin = byId("tab_login");
  const tabRegister = byId("tab_register");
  const btnLogin = byId("btn_login");
  const btnRegister = byId("btn_register");

  if (tabLogin) tabLogin.addEventListener("click", showLogin);
  if (tabRegister) tabRegister.addEventListener("click", showRegister);
  if (btnLogin) btnLogin.addEventListener("click", loginUser);
  if (btnRegister) btnRegister.addEventListener("click", registerUser);

  showLogin();
});