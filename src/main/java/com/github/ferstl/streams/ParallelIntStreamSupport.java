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
import java.util.IntSummaryStatistics;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.PrimitiveIterator.OfInt;
import java.util.Spliterator;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinTask;
import java.util.function.BiConsumer;
import java.util.function.IntBinaryOperator;
import java.util.function.IntConsumer;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;
import java.util.function.IntSupplier;
import java.util.function.IntToDoubleFunction;
import java.util.function.IntToLongFunction;
import java.util.function.IntUnaryOperator;
import java.util.function.ObjIntConsumer;
import java.util.function.Supplier;
import java.util.stream.DoubleStream;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import static java.util.Arrays.stream;
import static java.util.Objects.requireNonNull;
import static java.util.stream.StreamSupport.intStream;

/**
 * <p>
 * An implementation of {@link IntStream} which uses a custom {@link ForkJoinPool} for parallel aggregate operations.
 * This is the {@code int} primitive specialization of {@link ParallelStreamSupport}.
 * <p>
 * The following example illustrates an aggregate operation using {@link ParallelStreamSupport} and
 * {@link ParallelIntStreamSupport} with a custom {@link ForkJoinPool}, computing the sum of the weights of the red
 * widgets:
 * <pre>
 * ForkJoinPool pool = new ForkJoinPool();
 * int sum = ParallelStreamSupport.parallelStream(widgets, pool)
 *     .filter(w -&gt; w.getColor() == RED)
 *     .mapToInt(w -&gt; w.getWeight())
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
 * <li>The static factory methods of {@link IntStream}, which are meaningful for parallel streams</li>
 * <li>{@link Arrays#stream(int[])}</li>
 * <li>{@link StreamSupport#intStream(Spliterator.OfInt, boolean)}</li>
 * <li>{@link StreamSupport#intStream(Supplier, int, boolean)}</li>
 * </ul>
 *
 * @apiNote <p>
 * Internally, this stream wraps an {@code int} stream which is initially created in one of the static factory methods.
 * Whenever a non-terminal operation is called the underlying stream will be replaced with the result of calling the
 * same method on that stream. The return value of these operations is always this stream or, in case of operations
 * that return a different type of stream, one of {@link ParallelStreamSupport}, {@link ParallelLongStreamSupport} or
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
public class ParallelIntStreamSupport extends AbstractParallelStreamSupport<Integer, IntStream> implements IntStream {

    /**
     * Constructor for internal use within this package only.
     *
     * @param delegate Stream to delegate each operation.
     * @param workerPool Worker pool for executing terminal operations in parallel. Must not be {@code null}.
     */
    ParallelIntStreamSupport(IntStream delegate, ForkJoinPool workerPool) {
        super(delegate, workerPool);
    }

    /**
     * Creates a <strong>parallel</strong> {@code int} stream from the given Array. This operation is similar to calling
     * {@code Arrays.stream(array).parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param array Array to create the parallel stream from. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code int} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see Arrays#stream(int[])
     */
    public static IntStream parallelStream(int[] array, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> {@code int} stream from the given Spliterator. This operation is similar to
     * calling {@code StreamSupport.intStream(spliterator, true)} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param spliterator A {@code Spliterator.OfInt} describing the stream elements. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code int} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see StreamSupport#intStream(Spliterator.OfInt, boolean)
     */
    public static IntStream parallelStream(Spliterator.OfInt spliterator, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> {@code int} stream from the given Spliterator supplier. This operation is
     * similar to calling {@code StreamSupport.intStream(supplier, characteristics, true)} with the difference that a
     * parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param supplier A {@code Supplier} of a {@code Spliterator.OfInt}. Must not be {@code null}.
     * @param characteristics Spliterator characteristics of the supplied {@code Spliterator}. The characteristics must
     * be equal to {@code supplier.get().characteristics()}, otherwise undefined behavior may occur when terminal
     * operation commences.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code int} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see StreamSupport#intStream(Supplier, int, boolean)
     */
    public static IntStream parallelStream(Supplier<? extends Spliterator.OfInt> supplier, int characteristics, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> {@code int} stream from the given {@link Builder}. This operation is similar
     * to calling {@code builder.build().parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param builder The builder to create the stream from. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code int} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see IntStream#builder()
     */
    public static IntStream parallelStream(Builder builder, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> infinite ordered {@code int} stream produced by iterative application of a
     * function {@code f} to an initial element {@code seed}. This operation is similar to calling
     * {@code IntStream.iterate(seed, operator).parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param seed The initial element.
     * @param operator A function to be applied to to the previous element to produce a new element. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code int} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see IntStream#iterate(int, IntUnaryOperator)
     */
    public static IntStream iterate(int seed, IntUnaryOperator operator, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> infinite sequential unordered {@code int} stream where each element is
     * generated by the provided {@code IntSupplier}. This operation is similar to calling
     * {@code IntStream.generate(supplier).parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param supplier The {@code IntSupplier} of generated elements. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code int} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see IntStream#generate(IntSupplier)
     */
    public static IntStream generate(IntSupplier supplier, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> ordered {@code int} stream from {@code startInclusive} (inclusive) to
     * {@code endExclusive} (exclusive) by an incremental step of {@code 1}. This operation is similar to calling
     * {@code IntStream.range(startInclusive, endExclusive).parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param startInclusive the (inclusive) initial value
     * @param endExclusive the exclusive upper bound
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code int} stream that executes a terminal operation in the given {@link ForkJoinPool} for the
     * range of {@code int} elements.
     * @see IntStream#range(int, int)
     */
    public static IntStream range(int startInclusive, int endExclusive, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> ordered {@code int} stream from {@code startInclusive} (inclusive) to
     * {@code endInclusive} (inclusive) by an incremental step of {@code 1}. This operation is similar to calling
     * {@code IntStream.rangeClosed(startInclusive, endInclusive).parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param startInclusive the (inclusive) initial value
     * @param endInclusive the inclusive upper bound
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code int} stream that executes a terminal operation in the given {@link ForkJoinPool} for the
     * range of {@code int} elements.
     * @see IntStream#rangeClosed(int, int)
     */
    public static IntStream rangeClosed(int startInclusive, int endInclusive, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a lazily concatenated <strong>parallel</strong> {@code int} stream whose elements are all the elements of
     * the first stream followed by all the elements of the second stream. This operation is similar to calling
     * {@code IntStream.concat(a, b).parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param a The first stream. Must not be {@code null}.
     * @param b The second stream. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see IntStream#concat(IntStream, IntStream)
     */
    public static IntStream concat(IntStream a, IntStream b, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public IntStream filter(IntPredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public IntStream map(IntUnaryOperator mapper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <U> Stream<U> mapToObj(IntFunction<? extends U> mapper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public LongStream mapToLong(IntToLongFunction mapper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public DoubleStream mapToDouble(IntToDoubleFunction mapper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public IntStream flatMap(IntFunction<? extends IntStream> mapper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public IntStream distinct() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public IntStream sorted() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public IntStream peek(IntConsumer action) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public IntStream limit(long maxSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public IntStream skip(long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public IntStream takeWhile(IntPredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public IntStream dropWhile(IntPredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void forEach(IntConsumer action) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void forEachOrdered(IntConsumer action) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int[] toArray() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int reduce(int identity, IntBinaryOperator op) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OptionalInt reduce(IntBinaryOperator op) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <R> R collect(Supplier<R> supplier, ObjIntConsumer<R> accumulator, BiConsumer<R, R> combiner) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int sum() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OptionalInt min() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OptionalInt max() {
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
    public IntSummaryStatistics summaryStatistics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean anyMatch(IntPredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean allMatch(IntPredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean noneMatch(IntPredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OptionalInt findFirst() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OptionalInt findAny() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public LongStream asLongStream() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public DoubleStream asDoubleStream() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Stream<Integer> boxed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OfInt iterator() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public java.util.Spliterator.OfInt spliterator() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
