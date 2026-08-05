async function checkSession() {
  try {
    const response = await fetch("/api/chat", { method: "OPTIONS" });
    return response.status !== 401;
  } catch (err) {
    return false;
  }
}

function appendMessage(role, text) {
  const log = document.getElementById("chat-log");
  const line = document.createElement("div");
  line.className = role === "user" ? "msg-user" : "msg-assistant";
  line.textContent = (role === "user" ? "나: " : "챗봇: ") + text;
  log.appendChild(line);
  log.scrollTop = log.scrollHeight;
}

async function init() {
  const hasSession = await checkSession();
  document.getElementById("login-view").style.display = hasSession ? "none" : "block";
  document.getElementById("chat-view").style.display = hasSession ? "block" : "none";
  if (!hasSession) return;

  document.getElementById("chat-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    const input = document.getElementById("chat-input");
    const message = input.value.trim();
    if (!message) return;
    appendMessage("user", message);
    input.value = "";

    const response = await fetch("/api/chat", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ message }),
    });
    if (response.status === 401) {
      window.location.href = "/login";
      return;
    }
    try {
      const data = await response.json();
      appendMessage("assistant", data.answer ?? data.error ?? "오류가 발생했습니다.");
    } catch (err) {
      appendMessage("assistant", "응답을 처리하지 못했습니다.");
    }
  });
}

init();
