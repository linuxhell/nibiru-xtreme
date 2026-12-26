# Nibiru Xtreme 0.3.5

## Português brasileiro

- Downloads em partes não falham mais quando um pedido de parte dá tempo esgotado ou perde a conexão (espelhos lentos como o do SourceForge): o pedido é repetido até 3 vezes, com espera crescente. Se o servidor continuar sem responder, as partes já verificadas ficam guardadas e o download retoma de onde parou, em vez de recomeçar do zero.

Software alfa; não há garantia universal de desempenho, segurança ou ausência de bugs.

## English

- Segmented downloads no longer fail when a range request times out or loses its connection (slow mirrors such as SourceForge's): the request is retried up to 3 times with growing waits. If the server keeps not answering, the verified parts are kept and the download resumes where it stopped instead of restarting from zero.

Alpha software; no universal guarantee of performance, security or absence of bugs.

---

# Nibiru Xtreme 0.3.4

## Português brasileiro

- Quando um servidor recusa um download HTTP (403, 401, 429...), o log do motor registra `http.error_details`: cabeçalhos úteis da resposta, apenas os nomes dos cookies que o servidor tentou criar (nunca os valores), o início da página de erro e um palpite do motivo (proteção anti-robô, autenticação, limite de requisições).

Software alfa; não há garantia universal de desempenho, segurança ou ausência de bugs.

## English

- When a server refuses an HTTP download (403, 401, 429...), the engine log records `http.error_details`: useful response headers, only the names of cookies the server tried to set (never their values), the start of the error page and a best-guess reason (bot protection, authentication, rate limiting).

Alpha software; no universal guarantee of performance, security or absence of bugs.

---

# Nibiru Xtreme 0.3.3

## Português brasileiro

- Windows e macOS: os downloads HTTPS passam a validar certificados pelo verificador do próprio sistema, o que resolve servidores que falhavam com "emissor não confiável" embora o sistema os aceite. A validação continua ativa.
- `SSL_CERT_FILE`, `SSL_CERT_DIR`, certificado raiz adicional e HTTP/3 mantêm o comportamento anterior. O Linux não muda.

Software alfa; não há garantia universal de desempenho, segurança ou ausência de bugs.

## English

- Windows and macOS: HTTPS downloads now validate certificates with the system verifier, fixing servers that failed with "untrusted issuer" although the system accepts them. Validation stays enabled.
- `SSL_CERT_FILE`, `SSL_CERT_DIR`, an additional root certificate and HTTP/3 keep their previous behavior. Linux is unchanged.

## 简体中文

- Windows 和 macOS：HTTPS 下载现在使用系统验证器校验证书，修复系统可接受、但下载时提示“颁发者不受信任”的服务器。证书校验保持开启。
- `SSL_CERT_FILE`、`SSL_CERT_DIR`、附加根证书和 HTTP/3 的行为不变。Linux 无变化。
