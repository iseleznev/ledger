package org.seleznyov.iyu.kfin.ledgerservice.sdk;

import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.timeout.ReadTimeoutHandler;
import io.netty.handler.timeout.WriteTimeoutHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.tls.TlsConfig;
import org.seleznyov.iyu.kfin.ledgerservice.core.tls.TlsContextFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32;

import static org.seleznyov.iyu.kfin.ledgerservice.core.constants.TransferRequestConstants.*;

/**
 * Клиент для отправки transfer запросов по бинарному протоколу.
 *
 * TLS 1.3 Support:
 * - Supports TLS 1.3 with 1-RTT handshake (50% faster than TLS 1.2)
 * - Uses netty-tcnative (BoringSSL) for native performance
 * - AEAD cipher suites only (AES-GCM, ChaCha20-Poly1305)
 * - Server certificate validation
 * - Optional client certificate for mutual TLS
 * - Session resumption with 0-RTT for repeat connections
 */
public class NettyTransferClient {

    private static final Logger log = LoggerFactory.getLogger(NettyTransferClient.class);

    private final String host;
    private final int port;
    private final TlsConfig tlsConfig;
    private final SslContext sslContext;
    private EventLoopGroup group;
    private Channel channel;

    /**
     * Creates client without TLS (unencrypted connections).
     */
    public NettyTransferClient(String host, int port) {
        this(host, port, null);
    }

    /**
     * Creates client with optional TLS support.
     *
     * @param host Server host
     * @param port Server port
     * @param tlsConfig TLS configuration (null for unencrypted)
     */
    public NettyTransferClient(String host, int port, TlsConfig tlsConfig) {
        this.host = host;
        this.port = port;
        this.tlsConfig = tlsConfig;

        // Create SSL context if TLS is enabled
        if (tlsConfig != null && tlsConfig.isTlsEnabled()) {
            try {
                log.info("Initializing TLS 1.3 for client connecting to {}:{}", host, port);
                TlsContextFactory.logTlsInfo();
                TlsContextFactory.validateTls13Support();
                this.sslContext = TlsContextFactory.createClientContext(tlsConfig);
                log.info("TLS 1.3 enabled successfully for client");
            } catch (SSLException e) {
                throw new RuntimeException("Failed to initialize TLS context", e);
            }
        } else {
            this.sslContext = null;
            log.warn("TLS is DISABLED - client will use unencrypted connections to {}:{}", host, port);
        }
    }

    public void connect() throws InterruptedException {
        group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());

        Bootstrap bootstrap = new Bootstrap();
        bootstrap.group(group)
            .channel(NioSocketChannel.class)
            .option(ChannelOption.TCP_NODELAY, true)
            .option(ChannelOption.SO_KEEPALIVE, true)
            .handler(new ChannelInitializer<SocketChannel>() {
                @Override
                protected void initChannel(SocketChannel ch) {
                    ChannelPipeline pipeline = ch.pipeline();

                    // TLS Handler (if enabled) - MUST be first in pipeline
                    if (sslContext != null) {
                        SSLEngine sslEngine = sslContext.newEngine(ch.alloc(), host, port);

                        // Enable TLS 1.3 specific optimizations
                        sslEngine.setUseClientMode(true);  // Client mode
                        sslEngine.setEnabledProtocols(new String[]{"TLSv1.3"});

                        // Enable hostname verification (critical for security)
                        javax.net.ssl.SSLParameters sslParameters = sslEngine.getSSLParameters();
                        sslParameters.setEndpointIdentificationAlgorithm("HTTPS");
                        sslEngine.setSSLParameters(sslParameters);

                        // Enable session tickets for 0-RTT resumption
                        sslEngine.setEnableSessionCreation(true);

                        SslHandler sslHandler = new SslHandler(sslEngine);

                        // Configure handshake timeout
                        if (tlsConfig != null) {
                            sslHandler.setHandshakeTimeoutMillis(tlsConfig.getHandshakeTimeoutMillis());
                        }

                        pipeline.addLast("tls", sslHandler);

                        // Log successful TLS handshakes
                        final SslHandler finalSslHandler = sslHandler;
                        sslHandler.handshakeFuture().addListener(future -> {
                            if (future.isSuccess()) {
                                SSLEngine engine = finalSslHandler.engine();
                                log.info("TLS handshake completed: protocol={}, cipher={}",
                                        engine.getSession().getProtocol(),
                                        engine.getSession().getCipherSuite());
                            } else {
                                log.error("TLS handshake failed", future.cause());
                            }
                        });
                    }

                    // Timeout handlers (30 seconds read, 30 seconds write)
                    pipeline.addLast("readTimeout", new ReadTimeoutHandler(30, TimeUnit.SECONDS));
                    pipeline.addLast("writeTimeout", new WriteTimeoutHandler(30, TimeUnit.SECONDS));

                    // Response handler
                    pipeline.addLast("handler", new ResponseHandler());
                }
            });

        ChannelFuture future = bootstrap.connect(host, port).sync();
        channel = future.channel();

        // Wait for TLS handshake to complete (if TLS is enabled)
        if (sslContext != null) {
            SslHandler sslHandler = channel.pipeline().get(SslHandler.class);
            if (sslHandler != null) {
                log.info("Waiting for TLS handshake...");
                sslHandler.handshakeFuture().sync();
                log.info("TLS handshake completed successfully");
            }
        }

        log.info("Connected to {}:{}", host, port);
    }

    public CompletableFuture<Boolean> sendTransferRequest(
        long amount,
        UUID debitAccountId,
        UUID creditAccountId,
        long createdAt,
        UUID transferId,
        UUID idempotencyKey,
        long currencyCode
    ) {
        CompletableFuture<Boolean> responseFuture = new CompletableFuture<>();

        // Создаем ByteBuf согласно TransferRequestConstants (с CRC32)
        ByteBuf request = Unpooled.buffer(TRANSFER_REQUEST_SIZE);

        // Сохраняем начальную позицию для расчета CRC
        int startPosition = request.writerIndex();

        // Записываем версию протокола (4 байта)
        request.writeIntLE(TRANSFER_REQUEST_PROTOCOL_VERSION);

        // Записываем поля в little-endian формате
        request.writeLongLE(amount);
        request.writeLongLE(debitAccountId.getMostSignificantBits());
        request.writeLongLE(debitAccountId.getLeastSignificantBits());
        request.writeLongLE(creditAccountId.getMostSignificantBits());
        request.writeLongLE(creditAccountId.getLeastSignificantBits());
        request.writeLongLE(createdAt);
        request.writeLongLE(transferId.getMostSignificantBits());
        request.writeLongLE(transferId.getLeastSignificantBits());
        request.writeLongLE(idempotencyKey.getMostSignificantBits());
        request.writeLongLE(idempotencyKey.getLeastSignificantBits());
        request.writeLongLE(currencyCode);

        // Вычисляем CRC32 для всех записанных данных
        int crc32 = calculateCrc32(request, startPosition, TRANSFER_REQUEST_CRC_DATA_SIZE);

        // Записываем CRC32
        request.writeIntLE(crc32);

        // Дополняем до REQUEST_SIZE нулями (cache line padding)
        while (request.writableBytes() > 0) {
            request.writeByte(0);
        }

        channel.writeAndFlush(request).addListener((ChannelFutureListener) future -> {
            if (!future.isSuccess()) {
                responseFuture.completeExceptionally(future.cause());
            }
            // Ответ придет через ResponseHandler
        });

        return responseFuture;
    }

    /**
     * Вычисляет CRC32 для данных в ByteBuf.
     *
     * @param buf ByteBuf с данными
     * @param offset начальная позиция
     * @param length количество байт для проверки
     * @return CRC32 checksum
     */
    private static int calculateCrc32(ByteBuf buf, int offset, int length) {
        CRC32 crc = new CRC32();

        // Используем direct access для производительности
        if (buf.hasArray()) {
            // Heap buffer - direct array access
            byte[] array = buf.array();
            int arrayOffset = buf.arrayOffset() + offset;
            crc.update(array, arrayOffset, length);
        } else {
            // Direct buffer - copy to temporary array
            byte[] temp = new byte[length];
            buf.getBytes(offset, temp);
            crc.update(temp);
        }

        return (int) crc.getValue();
    }

    public void disconnect() {
        if (channel != null) {
            channel.close().awaitUninterruptibly();
        }
        if (group != null) {
            group.shutdownGracefully().awaitUninterruptibly();
        }
        log.info("Disconnected");
    }

    private static class ResponseHandler extends ChannelInboundHandlerAdapter {
        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            ByteBuf response = (ByteBuf) msg;
            try {
                byte statusCode = response.readByte();
                String status = switch (statusCode) {
                    case 0 -> "ACCEPTED (запрос принят в обработку, результат будет отправлен асинхронно)";
                    case 1 -> "ERROR (внутренняя ошибка сервера, можно повторить запрос)";
                    case 2 -> "DUPLICATE (дубликат запроса по idempotency key, оригинальный запрос обрабатывается)";
                    case 3 -> "RATE_LIMITED (превышен лимит запросов, нужно замедлиться)";
                    default -> "UNKNOWN (" + statusCode + ")";
                };
                log.info("Received response: {}", status);
            } finally {
                response.release();
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            log.error("Exception in client", cause);
            ctx.close();
        }
    }

    /**
     * Пример использования клиента
     */
    public static void main(String[] args) throws Exception {
        NettyTransferClient client = new NettyTransferClient("localhost", 8080);

        try {
            client.connect();

            // Отправляем тестовый transfer запрос
            UUID debitAccount = UUID.randomUUID();
            UUID creditAccount = UUID.randomUUID();
            UUID transferId = UUID.randomUUID();
            UUID idempotencyKey = UUID.randomUUID();

            log.info("Sending transfer request...");
            log.info("  Debit account: {}", debitAccount);
            log.info("  Credit account: {}", creditAccount);
            log.info("  Amount: 100");
            log.info("  Transfer ID: {}", transferId);

            CompletableFuture<Boolean> result = client.sendTransferRequest(
                100,                          // amount
                debitAccount,                 // debit account
                creditAccount,                // credit account
                System.currentTimeMillis(),   // created at
                transferId,                   // transfer ID
                idempotencyKey,               // idempotency key
                840                           // currency code (USD)
            );

            // Ждем немного и закрываем
            Thread.sleep(1000);

        } finally {
            client.disconnect();
        }
    }
}
