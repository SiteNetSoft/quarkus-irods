package org.sitenetsoft.quarkus.irods.deployment.devservices;

import java.io.IOException;
import java.io.Writer;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;

import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.BasicConstraints;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.cert.X509v3CertificateBuilder;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.openssl.jcajce.JcaPEMWriter;
import org.bouncycastle.operator.ContentSigner;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;

/**
 * The self-signed server certificate of the TLS-enabled Dev Service, generated at build time in
 * pure Java (BouncyCastle is a deployment-only dependency: it never reaches the application).
 * <p>
 * The pair is written once to {@code <build dir>/irods-devservices/} and reused while both files
 * exist, so a container started earlier (and shared through its label) keeps matching the files the
 * next build trusts. Delete the directory to get a new pair. Development and tests only.
 */
final class IrodsDevCertificate {

    static final String CERT_FILE = "server.crt";
    static final String KEY_FILE = "server.key";

    private static final Duration VALIDITY = Duration.ofDays(3650);

    private IrodsDevCertificate() {
    }

    /** Makes sure {@code dir} holds {@value #CERT_FILE} and {@value #KEY_FILE}; returns the directory. */
    static Path ensure(Path dir) {
        Path cert = dir.resolve(CERT_FILE);
        Path key = dir.resolve(KEY_FILE);
        try {
            Files.createDirectories(dir);
            if (Files.isRegularFile(cert) && Files.isRegularFile(key)) {
                return dir;
            }
            generate(cert, key);
            return dir;
        } catch (Exception e) {
            throw new IllegalStateException("Cannot generate the iRODS Dev Service TLS certificate in " + dir, e);
        }
    }

    private static void generate(Path cert, Path key) throws Exception {
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
        kpg.initialize(2048);
        KeyPair pair = kpg.generateKeyPair();

        // Subject and issuer are the same name: self-signed.
        X500Name name = new X500Name("CN=localhost");
        Instant now = Instant.now();
        X509v3CertificateBuilder b = new JcaX509v3CertificateBuilder(name, new BigInteger(64, new SecureRandom()),
                Date.from(now.minus(Duration.ofMinutes(5))), Date.from(now.plus(VALIDITY)), name,
                pair.getPublic());
        // The names the application may connect to. The client trusts only this certificate anyway.
        b.addExtension(Extension.subjectAlternativeName, false, new GeneralNames(new GeneralName[] {
                new GeneralName(GeneralName.dNSName, "localhost"),
                new GeneralName(GeneralName.iPAddress, "127.0.0.1"),
                new GeneralName(GeneralName.iPAddress, "::1") }));
        // A server certificate, not a CA: it only vouches for itself.
        b.addExtension(Extension.basicConstraints, true, new BasicConstraints(false));
        ContentSigner signer = new JcaContentSignerBuilder("SHA256withRSA").build(pair.getPrivate());

        writePem(cert, new JcaX509CertificateConverter().getCertificate(b.build(signer)));
        // Private key: PKCS#8 PEM, readable by the owner only (the container's root copies it).
        writePem(key, pair.getPrivate());
        Files.setPosixFilePermissions(key, PosixFilePermissions.fromString("rw-------"));
    }

    private static void writePem(Path file, Object pemObject) throws IOException {
        try (Writer w = Files.newBufferedWriter(file); JcaPEMWriter pem = new JcaPEMWriter(w)) {
            pem.writeObject(pemObject);
        }
    }
}
