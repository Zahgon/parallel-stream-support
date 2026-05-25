/*
 * Copyright (c) 2016 Stefan Ferstl <st.ferstl@gmail.com>
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */
package com.github.ferstl.streams;

import java.util.Arrays;
import java.util.LongSummaryStatistics;
import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.PrimitiveIterator.OfLong;
import java.util.Spliterator;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinTask;
import java.util.function.BiConsumer;
import java.util.function.LongBinaryOperator;
import java.util.function.LongConsumer;
import java.util.function.LongFunction;
import java.util.function.LongPredicate;
import java.util.function.LongSupplier;
import java.util.function.LongToDoubleFunction;
import java.util.function.LongToIntFunction;
import java.util.function.LongUnaryOperator;
import java.util.function.ObjLongConsumer;
import java.util.function.Supplier;
import java.util.stream.DoubleStream;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import static java.util.Arrays.stream;
import static java.util.Objects.requireNonNull;
import static java.util.stream.StreamSupport.longStream;

/**
 * <p>
 * An implementation of {@link LongStream} which uses a custom {@link ForkJoinPool} for parallel aggregate operations.
 * This is the {@code long} primitive specialization of {@link ParallelStreamSupport}.
 * <p>
 * The following example illustrates an aggregate operation using {@link ParallelStreamSupport} and
 * {@link ParallelLongStreamSupport} with a custom {@link ForkJoinPool}, computing the sum of the weights of the red
 * widgets:
 * <pre>
 * ForkJoinPool pool = new ForkJoinPool();
 * long sum = ParallelStreamSupport.parallelStream(widgets, pool)
 *     .filter(w -&gt; w.getColor() == RED)
 *     .mapToLong(w -&gt; w.getWeight())
 *     .sum();
 * </pre>
 * <p>
 * In case this stream is configured for parallel execution, i.e. {@link #isParallel()} returns {@code true}, a
 * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
 * operation</a> will be executed as {@link ForkJoinTask} in the custom {@link ForkJoinPool}. Otherwise it will be
 * executed in the calling thread.
 * </p>
 * This implementation offers various factory methods which are based on:
 * <ul>
 * <li>The static factory methods of {@link LongStream}, which are meaningful for parallel streams</li>
 * <li>{@link Arrays#stream(long[])}</li>
 * <li>{@link StreamSupport#longStream(Spliterator.OfLong, boolean)}</li>
 * <li>{@link StreamSupport#longStream(Supplier, int, boolean)}</li>
 * </ul>
 *
 * @apiNote <p>
 * Internally, this stream wraps a {@code long} stream which is initially created in one of the static factory methods.
 * Whenever a non-terminal operation is called the underlying stream will be replaced with the result of calling the
 * same method on that stream. The return value of these operations is always this stream or, in case of operations
 * that return a different type of stream, one of {@link ParallelStreamSupport}, {@link ParallelIntStreamSupport} or
 * {@link ParallelDoubleStreamSupport}.
 * </p>
 * <p>
 * Although each factory method returns a parallel stream, calling {@link #sequential()} is still possible and leads to
 * sequential execution of a terminal operation within the calling thread.
 * </p>
 * @implNote <p>
 * See the class documentation for {@link Stream} and the package documentation for
 * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html">java.util.stream</a> for
 * additional specification.
 * </p>
 */
public class ParallelLongStreamSupport extends AbstractParallelStreamSupport<Long, LongStream> implements LongStream {

    /**
     * Constructor for internal use within this package only.
     *
     * @param delegate Stream to delegate each operation.
     * @param workerPool Worker pool for executing terminal operations in parallel. Must not be {@code null}.
     */
    ParallelLongStreamSupport(LongStream delegate, ForkJoinPool workerPool) {
        super(delegate, workerPool);
    }

    /**
     * Creates a <strong>parallel</strong> {@code long} stream from the given Array. This operation is similar to calling
     * {@code Arrays.stream(array).parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param array Array to create the parallel stream from. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code long} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see Arrays#stream(long[])
     */
    public static LongStream parallelStream(long[] array, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> {@code long} stream from the given Spliterator. This operation is similar to
     * calling {@code StreamSupport.longStream(spliterator, true)} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param spliterator A {@code Spliterator.OfLong} describing the stream elements. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code long} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see StreamSupport#longStream(Spliterator.OfLong, boolean)
     */
    public static LongStream parallelStream(Spliterator.OfLong spliterator, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> {@code long} stream from the given Spliterator supplier. This operation is
     * similar to calling {@code StreamSupport.longStream(supplier, characteristics, true)} with the difference that a
     * parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param supplier A {@code Supplier} of a {@code Spliterator.OfLong}. Must not be {@code null}.
     * @param characteristics Spliterator characteristics of the supplied {@code Spliterator}. The characteristics must
     * be equal to {@code supplier.get().characteristics()}, otherwise undefined behavior may occur when terminal
     * operation commences.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code long} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see StreamSupport#longStream(Supplier, int, boolean)
     */
    public static LongStream parallelStream(Supplier<? extends Spliterator.OfLong> supplier, int characteristics, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> {@code long} stream from the given {@link Builder}. This operation is similar
     * to calling {@code builder.build().parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param builder The builder to create the stream from. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code long} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * builder()
     */
    public static LongStream parallelStream(Builder builder, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> infinite ordered {@code long} stream produced by iterative application of a
     * function {@code f} to an initial element {@code seed}. This operation is similar to calling
     * {@code LongStream.iterate(seed, operator).parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param seed The initial element.
     * @param operator A function to be applied to to the previous element to produce a new element. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code long} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see LongStream#iterate(long, LongUnaryOperator)
     */
    public static LongStream iterate(long seed, LongUnaryOperator operator, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> infinite sequential unordered {@code long} stream where each element is
     * generated by the provided {@code LongSupplier}. This operation is similar to calling
     * {@code LongStream.generate(supplier).parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param supplier The {@code LongSupplier} of generated elements. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code long} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see LongStream#generate(LongSupplier)
     */
    public static LongStream generate(LongSupplier supplier, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> ordered {@code long} stream from {@code startInclusive} (inclusive) to
     * {@code endExclusive} (exclusive) by an incremental step of {@code 1}. This operation is similar to calling
     * {@code LongStream.range(startInclusive, endExclusive).parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param startInclusive the (inclusive) initial value
     * @param endExclusive the exclusive upper bound
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code long} stream that executes a terminal operation in the given {@link ForkJoinPool} for
     * the range of {@code long} elements.
     * @see LongStream#range(long, long)
     */
    public static LongStream range(long startInclusive, long endExclusive, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> ordered {@code long} stream from {@code startInclusive} (inclusive) to
     * {@code endInclusive} (inclusive) by an incremental step of {@code 1}. This operation is similar to calling
     * {@code LongStream.rangeClosed(startInclusive, endInclusive).parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param startInclusive the (inclusive) initial value
     * @param endInclusive the inclusive upper bound
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code long} stream that executes a terminal operation in the given {@link ForkJoinPool} for
     * the range of {@code long} elements.
     * @see LongStream#rangeClosed(long, long)
     */
    public static LongStream rangeClosed(long startInclusive, long endInclusive, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a lazily concatenated <strong>parallel</strong> {@code long} stream whose elements are all the elements of
     * the first stream followed by all the elements of the second stream. This operation is similar to calling
     * {@code LongStream.concat(a, b).parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param a The first stream. Must not be {@code null}.
     * @param b The second stream. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see LongStream#concat(LongStream, LongStream)
     */
    public static LongStream concat(LongStream a, LongStream b, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public LongStream filter(LongPredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public LongStream map(LongUnaryOperator mapper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <U> Stream<U> mapToObj(LongFunction<? extends U> mapper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public IntStream mapToInt(LongToIntFunction mapper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public DoubleStream mapToDouble(LongToDoubleFunction mapper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public LongStream flatMap(LongFunction<? extends LongStream> mapper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public LongStream distinct() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public LongStream sorted() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public LongStream peek(LongConsumer action) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public LongStream limit(long maxSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public LongStream skip(long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public LongStream takeWhile(LongPredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public LongStream dropWhile(LongPredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void forEach(LongConsumer action) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void forEachOrdered(LongConsumer action) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long[] toArray() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long reduce(long identity, LongBinaryOperator op) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OptionalLong reduce(LongBinaryOperator op) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <R> R collect(Supplier<R> supplier, ObjLongConsumer<R> accumulator, BiConsumer<R, R> combiner) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long sum() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OptionalLong min() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OptionalLong max() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public long count() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OptionalDouble average() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public LongSummaryStatistics summaryStatistics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean anyMatch(LongPredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean allMatch(LongPredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean noneMatch(LongPredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OptionalLong findFirst() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OptionalLong findAny() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public DoubleStream asDoubleStream() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Stream<Long> boxed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OfLong iterator() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public java.util.Spliterator.OfLong spliterator() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
