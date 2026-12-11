package com.faforever.messagebroker.integration;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.Base64;
import java.util.Map;
import java.util.stream.Stream;

/// Replaces Hydra for the integration tests. Generates an RSA key pair, points JWT verification at the public key and
/// the SmallRye JWT builder at the private key, so tests can sign their own access tokens with `Jwt...sign()`.
public class JwtKeyTestResource implements QuarkusTestResourceLifecycleManager {

    public static final String ISSUER = "https://faf-integration-test";

    private Path keyDirectory = Path.of("");

    @Override
    public Map<String, String> start() {
        try {
            KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
            generator.initialize(2048);
            KeyPair keyPair = generator.generateKeyPair();

            keyDirectory = Files.createTempDirectory("faf-jwt");
            Path publicKey = writePem(keyDirectory.resolve("public-key.pem"), "PUBLIC KEY",
                                      keyPair.getPublic().getEncoded());
            Path privateKey = writePem(keyDirectory.resolve("private-key.pem"), "PRIVATE KEY",
                                       keyPair.getPrivate().getEncoded());

            return Map.of("mp.jwt.verify.publickey.location", publicKey.toUri().toString(),
                          "mp.jwt.verify.key-format", "PEM_KEY",
                          "mp.jwt.verify.issuer", ISSUER,
                          "smallrye.jwt.sign.key.location", privateKey.toUri().toString(),
                          "smallrye.jwt.new-token.issuer", ISSUER);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Unable to generate JWT key pair", e);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Path writePem(Path path, String type, byte[] encoded) throws IOException {
        String body = Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII)).encodeToString(encoded);
        return Files.writeString(path, "-----BEGIN %s-----\n%s\n-----END %s-----\n".formatted(type, body, type));
    }

    @Override
    public void stop() {
        try (Stream<Path> files = Files.list(keyDirectory)) {
            for (Path file : files.toList()) {
                Files.deleteIfExists(file);
            }
            Files.deleteIfExists(keyDirectory);
        } catch (IOException _) {
            // Best effort cleanup of temporary files
        }
    }
}
