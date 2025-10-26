package org.seleznyov.iyu.kfin.ledgerservice.server.netty.handler;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.handler.MWSRRingBufferHandler;
import org.seleznyov.iyu.kfin.ledgerservice.core.ringbuffer.stamper.TransferRequestRingBufferStamper;
import org.seleznyov.iyu.kfin.ledgerservice.server.netty.protocol.TransferResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handler для обработки transfer запросов.
 * Записывает данные в общий MWSR RingBuffer.
 *
 * Возвращает:
 * - ACCEPTED: запрос успешно принят в обработку, результат будет отправлен асинхронно
 * - ERROR: внутренняя ошибка при приеме запроса (переполнение буфера, ошибка записи)
 */
public class TransferRequestHandler extends SimpleChannelInboundHandler<ByteBuf> {

    private static final Logger log = LoggerFactory.getLogger(TransferRequestHandler.class);
    private static final int MAX_STAMP_ATTEMPTS = 1000;

    private final MWSRRingBufferHandler ringBuffer;

    public TransferRequestHandler(MWSRRingBufferHandler ringBuffer) {
        this.ringBuffer = ringBuffer;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, ByteBuf msg) {
        try {
            // Создаем stamper для записи данных в ring buffer
            TransferRequestRingBufferStamper stamper = new TransferRequestRingBufferStamper(msg.retain());

            // Пытаемся записать в MWSR ring buffer
            boolean accepted = ringBuffer.tryStampForward(stamper, MAX_STAMP_ATTEMPTS);

            if (accepted) {
                // Запрос принят в обработку, результат будет отправлен асинхронно
                ctx.writeAndFlush(TransferResponse.ACCEPTED);
            } else {
                // Не удалось принять запрос (переполнение буфера)
                log.warn("Failed to accept transfer request into ring buffer after {} attempts - buffer overflow",
                    MAX_STAMP_ATTEMPTS);
                ctx.writeAndFlush(TransferResponse.ERROR);
            }
        } catch (Exception e) {
            // Внутренняя ошибка при обработке запроса
            log.error("Internal error processing transfer request", e);
            ctx.writeAndFlush(TransferResponse.ERROR);
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("Exception in TransferRequestHandler", cause);
        ctx.close();
    }
}