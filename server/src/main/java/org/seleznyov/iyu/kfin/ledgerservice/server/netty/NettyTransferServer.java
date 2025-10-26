package org.seleznyov.iyu.kfin.ledgerservice.server.netty;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.timeout.ReadTimeoutHandler;
import io.netty.handler.timeout.WriteTimeoutHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.MWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.tls.TlsConfig;
import org.seleznyov.iyu.kfin.ledgerservice.core.tls.TlsContextFactory;
import org.seleznyov.iyu.kfin.ledgerservice.server.netty.handler.TransferRequestHandler;
import org.seleznyov.iyu.kfin.ledgerservice.server.netty.protocol.TransferRequestDecoder;
import org.seleznyov.iyu.kfin.ledgerservice.server.netty.protocol.TransferResponseEncoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import java.util.concurrent.TimeUnit;

/**
 * Netty сервер для приема transfer запросов по бинарному протоколу.
 * Использует несколько worker потоков, которые записывают в общий MWSR RingBuffer.
 *
 * TLS 1.3 Support:
 * - Supports TLS 1.3 with 1-RTT handshake (50% faster than TLS 1.2)
 * - Uses netty-tcnative (BoringSSL) for native performance
 * - AEAD cipher suites only (AES-GCM, ChaCha20-Poly1305)
 * - Optional mutual TLS (client certificate authentication)
 * - Session resumption with 0-RTT for repeat connections
 */
public class NettyTransferServer {

    private static final Logger log = LoggerFactory.getLogger(NettyTransferServer.class);

    private final int port;
    private final int workerThreads;
    private final MWSRRingBufferHandler ringBuffer;
    private final TlsConfig tlsConfig;
    private final SslContext sslContext;

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;

    /**
     * Creates server without TLS (unencrypted connections).
     */
    public NettyTransferServer(int port, int workerThreads, MWSRRingBufferHandler ringBuffer) {
        this(port, workerThreads, ringBuffer, null);
    }

    /**
     * Creates server with optional TLS support.
     *
     * @param port Server port
     * @param workerThreads Number of worker threads
     * @param ringBuffer MWSR ring buffer for requests
     * @param tlsConfig TLS configuration (null for unencrypted)
     */
    public NettyTransferServer(int port, int workerThreads, MWSRRingBufferHandler ringBuffer, TlsConfig tlsConfig) {
        this.port = port;
        this.workerThreads = workerThreads;
        this.ringBuffer = ringBuffer;
        this.tlsConfig = tlsConfig;

        // Create SSL context if TLS is enabled
        if (tlsConfig != null && tlsConfig.isTlsEnabled()) {
            try {
                log.info("Initializing TLS 1.3 for server on port {}", port);
                TlsContextFactory.logTlsInfo();
                TlsContextFactory.validateTls13Support();
                this.sslContext = TlsContextFactory.createServerContext(tlsConfig);
                log.info("TLS 1.3 enabled successfully for server");
            } catch (SSLException e) {
                throw new RuntimeException("Failed to initialize TLS context", e);
            }
        } else {
            this.sslContext = null;
            log.warn("TLS is DISABLED - server will accept unencrypted connections on port {}", port);
        }
    }

    public void start() throws InterruptedException {
        bossGroup = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        workerGroup = new MultiThreadIoEventLoopGroup(workerThreads, NioIoHandler.newFactory());

        try {
            ServerBootstrap bootstrap = new ServerBootstrap();
            bootstrap.group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 1024)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline pipeline = ch.pipeline();

                        // TLS Handler (if enabled) - MUST be first in pipeline
                        if (sslContext != null) {
                            SSLEngine sslEngine = sslContext.newEngine(ch.alloc());

                            // Enable TLS 1.3 specific optimizations
                            sslEngine.setUseClientMode(false);  // Server mode
                            sslEngine.setEnabledProtocols(new String[]{"TLSv1.3"});

                            // Optional: Enable session tickets for 0-RTT resumption
                            // This allows clients to resume without full handshake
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

                        // Декодер: ByteBuf -> ByteBuf (фиксированный размер)
                        pipeline.addLast("decoder", new TransferRequestDecoder());

                        // Энкодер: TransferResponse -> ByteBuf
                        pipeline.addLast("encoder", new TransferResponseEncoder());

                        // Handler: записывает в MWSR ring buffer
                        pipeline.addLast("handler", new TransferRequestHandler(ringBuffer));
                    }
                });

            // Bind and start to accept incoming connections
            ChannelFuture future = bootstrap.bind(port).sync();
            serverChannel = future.channel();
            log.info("Netty transfer server started on port {}", port);

        } catch (Exception e) {
            log.error("Failed to start Netty server", e);
            shutdown();
            throw e;
        }
    }

    public void shutdown() {
        log.info("Shutting down Netty transfer server...");

        if (serverChannel != null) {
            serverChannel.close().awaitUninterruptibly();
        }

        if (workerGroup != null) {
            workerGroup.shutdownGracefully().awaitUninterruptibly();
        }

        if (bossGroup != null) {
            bossGroup.shutdownGracefully().awaitUninterruptibly();
        }

        log.info("Netty transfer server shut down");
    }

    public void awaitShutdown() throws InterruptedException {
        if (serverChannel != null) {
            serverChannel.closeFuture().sync();
        }
    }
}