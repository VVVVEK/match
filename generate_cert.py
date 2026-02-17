import datetime
from cryptography import x509
from cryptography.x509.oid import NameOID
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives import serialization
import os

def generate_self_signed_cert():
    print("正在生成自签名证书...")
    
    # 1. 生成私钥
    key = rsa.generate_private_key(
        public_exponent=65537,
        key_size=2048,
    )

    # 2. 构造证书信息
    subject = issuer = x509.Name([
        x509.NameAttribute(NameOID.COUNTRY_NAME, u"CN"),
        x509.NameAttribute(NameOID.STATE_OR_PROVINCE_NAME, u"Guangdong"),
        x509.NameAttribute(NameOID.LOCALITY_NAME, u"Shenzhen"),
        x509.NameAttribute(NameOID.ORGANIZATION_NAME, u"MatchMaster"),
        x509.NameAttribute(NameOID.COMMON_NAME, u"localhost"),
    ])

    cert = x509.CertificateBuilder().subject_name(
        subject
    ).issuer_name(
        issuer
    ).public_key(
        key.public_key()
    ).serial_number(
        x509.random_serial_number()
    ).not_valid_before(
        datetime.datetime.utcnow()
    ).not_valid_after(
        # 证书有效期 10 年
        datetime.datetime.utcnow() + datetime.timedelta(days=3650)
    ).add_extension(
        x509.SubjectAlternativeName([
            x509.DNSName(u"localhost"),
            x509.IPAddress(datetime.sys.modules['ipaddress'].ip_address('127.0.0.1')),
            # 这里也可以添加局域网 IP，如果不确定，使用通配符或稍后在浏览器信任即可
        ]),
        critical=False,
    ).sign(key, hashes.SHA256())

    # 3. 写入文件
    with open("key.pem", "wb") as f:
        f.write(key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.TraditionalOpenSSL,
            encryption_algorithm=serialization.NoEncryption(),
        ))

    with open("cert.pem", "wb") as f:
        f.write(cert.public_bytes(serialization.Encoding.PEM))

    print("✅ 成功生成 cert.pem 和 key.pem！")
    print("提示：现在您可以重新运行 python web_server.py 开启 HTTPS 了。")

if __name__ == "__main__":
    try:
        import cryptography
    except ImportError:
        print("未检测到 cryptography 库，正在为您安装...")
        os.system("pip install cryptography")
        
    import ipaddress # 确保引用
    generate_self_signed_cert()
