package org.seleznyov.iyu.kfin.ledgerservice.server.netty.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

/**
 * Энкодер для ответов на transfer запросы.
 * Отправляет статус: 1 байт
 *   0 = ACCEPTED (запрос принят в обработку)
 *   1 = ERROR (внутренняя ошибка)
 */
public class TransferResponseEncoder extends MessageToByteEncoder<TransferResponse> {

    @Override
    protected void encode(ChannelHandlerContext ctx, TransferResponse msg, ByteBuf out) {
        out.writeByte(msg.status().code());
    }
}