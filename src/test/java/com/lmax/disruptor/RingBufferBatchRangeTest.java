// SPDX-License-Identifier: Apache-2.0
package com.lmax.disruptor;

import com.lmax.disruptor.dsl.ProducerType;
import com.lmax.disruptor.support.StubEvent;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RingBufferBatchRangeTest
{
    private static final int START = Integer.MAX_VALUE;
    private static final Integer[] VALUES = {7, 11};
    private static final EventTranslatorOneArg<StubEvent, Integer> ONE = (event, sequence, a) -> event.setValue(a);
    private static final EventTranslatorTwoArg<StubEvent, Integer, Integer> TWO =
        (event, sequence, a, b) -> event.setValue(a + b);
    private static final EventTranslatorThreeArg<StubEvent, Integer, Integer, Integer> THREE =
        (event, sequence, a, b, c) -> event.setValue(a + b + c);
    private static final EventTranslatorVararg<StubEvent> VARARGS =
        (event, sequence, args) -> event.setValue((Integer) args[0]);

    @ParameterizedTest
    @EnumSource(ProducerType.class)
    void shouldRejectOverflowBeforeClaimingAnySequence(final ProducerType type)
    {
        final Translator[] translators = {new Translator()};
        final Object[][] args = {VALUES};
        assertAll(
            () -> reject(type, ring -> ring.publishEvents(translators, START, 1)),
            () -> reject(type, ring -> ring.tryPublishEvents(translators, START, 1)),
            () -> reject(type, ring -> ring.publishEvents(ONE, START, 1, VALUES)),
            () -> reject(type, ring -> ring.tryPublishEvents(ONE, START, 1, VALUES)),
            () -> reject(type, ring -> ring.publishEvents(TWO, START, 1, VALUES, VALUES)),
            () -> reject(type, ring -> ring.tryPublishEvents(TWO, START, 1, VALUES, VALUES)),
            () -> reject(type, ring -> ring.publishEvents(THREE, START, 1, VALUES, VALUES, VALUES)),
            () -> reject(type, ring -> ring.tryPublishEvents(THREE, START, 1, VALUES, VALUES, VALUES)),
            () -> reject(type, ring -> ring.publishEvents(VARARGS, START, 1, args)),
            () -> reject(type, ring -> ring.tryPublishEvents(VARARGS, START, 1, args)));
    }

    @ParameterizedTest
    @EnumSource(ProducerType.class)
    void shouldRejectAnInvalidSliceEvenWhenNoCapacityIsAvailable(final ProducerType type)
    {
        final RingBuffer<StubEvent> ring = create(type);
        ring.addGatingSequences(new Sequence());
        ring.publishEvents(ONE, 0, 2, VALUES);
        assertFalse(ring.tryPublishEvents(ONE, 0, 1, VALUES));
        assertThrows(IllegalArgumentException.class, () -> ring.tryPublishEvents(ONE, START - 1, 2, VALUES));
        assertEquals(1L, ring.getCursor());
    }

    @ParameterizedTest
    @EnumSource(ProducerType.class)
    void shouldPreserveValidEndpointsAndCheckEveryArray(final ProducerType type)
    {
        final RingBuffer<StubEvent> ring = create(type);
        final Integer[] shorter = {1};
        assertThrows(IllegalArgumentException.class, () -> ring.publishEvents(TWO, 1, 1, VALUES, shorter));
        assertThrows(IllegalArgumentException.class, () -> ring.tryPublishEvents(THREE, 1, 1, VALUES, VALUES, shorter));
        assertEquals(-1L, ring.getCursor());
        ring.publishEvents(ONE, 1, 1, VALUES);
        assertTrue(ring.tryPublishEvents(ONE, 0, 1, VALUES));
        assertEquals(11, ring.get(0).getValue());
        assertEquals(7, ring.get(1).getValue());
    }

    private static void reject(final ProducerType type, final Consumer<RingBuffer<StubEvent>> action)
    {
        final RingBuffer<StubEvent> ring = create(type);
        assertAll(
            () -> assertThrows(IllegalArgumentException.class, () -> action.accept(ring)),
            () -> assertEquals(-1L, ring.getCursor()),
            () -> assertFalse(ring.isAvailable(0)));
        ring.publishEvent(ONE, 17);
        assertEquals(0L, ring.getCursor());
        assertEquals(17, ring.get(0).getValue());
    }

    private static RingBuffer<StubEvent> create(final ProducerType type)
    {
        return RingBuffer.create(type, StubEvent.EVENT_FACTORY, 2, new BlockingWaitStrategy());
    }

    private static final class Translator implements EventTranslator<StubEvent>
    {
        @Override
        public void translateTo(final StubEvent event, final long sequence)
        {
            event.setValue(1);
        }
    }
}
