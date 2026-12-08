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
