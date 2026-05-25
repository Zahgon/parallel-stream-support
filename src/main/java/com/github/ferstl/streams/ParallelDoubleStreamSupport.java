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
import java.util.DoubleSummaryStatistics;
import java.util.OptionalDouble;
import java.util.PrimitiveIterator.OfDouble;
import java.util.Spliterator;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinTask;
import java.util.function.BiConsumer;
import java.util.function.DoubleBinaryOperator;
import java.util.function.DoubleConsumer;
import java.util.function.DoubleFunction;
import java.util.function.DoublePredicate;
import java.util.function.DoubleSupplier;
import java.util.function.DoubleToIntFunction;
import java.util.function.DoubleToLongFunction;
import java.util.function.DoubleUnaryOperator;
import java.util.function.ObjDoubleConsumer;
import java.util.function.Supplier;
import java.util.stream.DoubleStream;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import static java.util.Arrays.stream;
import static java.util.Objects.requireNonNull;
import static java.util.stream.StreamSupport.doubleStream;

/**
 * <p>
 * An implementation of {@link DoubleStream} which uses a custom {@link ForkJoinPool} for parallel aggregate
 * operations. This is the {@code double} primitive specialization of {@link ParallelStreamSupport}.
 * <p>
 * The following example illustrates an aggregate operation using {@link ParallelStreamSupport} and
 * {@link ParallelDoubleStreamSupport} with a custom {@link ForkJoinPool}, computing the sum of the weights of the red
 * widgets:
 * <pre>
 * ForkJoinPool pool = new ForkJoinPool();
 * double sum = ParallelStreamSupport.parallelStream(widgets, pool)
 *     .filter(w -&gt; w.getColor() == RED)
 *     .mapToDouble(w -&gt; w.getWeight())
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
 * <li>The static factory methods of {@link DoubleStream}, which are meaningful for parallel streams</li>
 * <li>{@link Arrays#stream(double[])}</li>
 * <li>{@link StreamSupport#doubleStream(Spliterator.OfDouble, boolean)}</li>
 * <li>{@link StreamSupport#doubleStream(Supplier, int, boolean)}</li>
 * </ul>
 *
 * @apiNote <p>
 * Internally, this stream wraps a {@code double} stream which is initially created in one of the static factory
 * methods. Whenever a non-terminal operation is called the underlying stream will be replaced with the result of
 * calling the same method on that stream. The return value of these operations is always this stream or, in case of
 * operations that return a different type of stream, one of {@link ParallelStreamSupport},
 * {@link ParallelIntStreamSupport} or {@link ParallelLongStreamSupport}.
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
public class ParallelDoubleStreamSupport extends AbstractParallelStreamSupport<Double, DoubleStream> implements DoubleStream {

    /**
     * Constructor for internal use within this package only.
     *
     * @param delegate Stream to delegate each operation.
     * @param workerPool Worker pool for executing terminal operations in parallel. Must not be {@code null}.
     */
    ParallelDoubleStreamSupport(DoubleStream delegate, ForkJoinPool workerPool) {
        super(delegate, workerPool);
    }

    /**
     * Creates a <strong>parallel</strong> {@code double} stream from the given Array. This operation is similar to
     * calling {@code Arrays.stream(array).parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param array Array to create the parallel stream from. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code double} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see Arrays#stream(int[])
     */
    public static DoubleStream parallelStream(double[] array, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> {@code double} stream from the given Spliterator. This operation is similar to
     * calling {@code StreamSupport.doubleStream(spliterator, true)} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param spliterator A {@code Spliterator.OfDouble} describing the stream elements. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code double} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see StreamSupport#doubleStream(Spliterator.OfDouble, boolean)
     */
    public static DoubleStream parallelStream(Spliterator.OfDouble spliterator, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> {@code double} stream from the given Spliterator supplier. This operation is
     * similar to calling {@code StreamSupport.doubleStream(supplier, characteristics, true)} with the difference that a
     * parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param supplier A {@code Supplier} of a {@code Spliterator.OfDouble}. Must not be {@code null}.
     * @param characteristics Spliterator characteristics of the supplied {@code Spliterator}. The characteristics must
     * be equal to {@code supplier.get().characteristics()}, otherwise undefined behavior may occur when terminal
     * operation commences.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code double} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see StreamSupport#doubleStream(Supplier, int, boolean)
     */
    public static DoubleStream parallelStream(Supplier<? extends Spliterator.OfDouble> supplier, int characteristics, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> {@code double} stream from the given {@link Builder}. This operation is
     * similar to calling {@code builder.build().parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param builder The builder to create the stream from. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code double} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see DoubleStream#builder()
     */
    public static DoubleStream parallelStream(Builder builder, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> infinite ordered {@code double} stream produced by iterative application of a
     * function {@code f} to an initial element {@code seed}. This operation is similar to calling
     * {@code DoubleStream.iterate(seed, operator).parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param seed The initial element.
     * @param operator A function to be applied to to the previous element to produce a new element. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code double} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see DoubleStream#iterate(double, DoubleUnaryOperator)
     */
    public static DoubleStream iterate(double seed, DoubleUnaryOperator operator, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a <strong>parallel</strong> infinite sequential unordered {@code double} stream where each element is
     * generated by the provided {@code DoubleSupplier}. This operation is similar to calling
     * {@code DoubleStream.generate(supplier).parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param supplier The {@code DoubleSupplier} of generated elements. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel {@code double} stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see DoubleStream#generate(DoubleSupplier)
     */
    public static DoubleStream generate(DoubleSupplier supplier, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Creates a lazily concatenated <strong>parallel</strong> {@code double} stream whose elements are all the elements
     * of the first stream followed by all the elements of the second stream. This operation is similar to calling
     * {@code DoubleStream.concat(a, b).parallel()} with the difference that a parallel
     * <a href="https://docs.oracle.com/javase/8/docs/api/java/util/stream/package-summary.html#StreamOps">terminal
     * operation</a> will be executed in the given {@link ForkJoinPool}.
     *
     * @param a The first stream. Must not be {@code null}.
     * @param b The second stream. Must not be {@code null}.
     * @param workerPool Thread pool for parallel execution of a terminal operation. Must not be {@code null}.
     * @return A parallel stream that executes a terminal operation in the given {@link ForkJoinPool}.
     * @see DoubleStream#concat(DoubleStream, DoubleStream)
     */
    public static DoubleStream concat(DoubleStream a, DoubleStream b, ForkJoinPool workerPool) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public DoubleStream filter(DoublePredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public DoubleStream map(DoubleUnaryOperator mapper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <U> Stream<U> mapToObj(DoubleFunction<? extends U> mapper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public IntStream mapToInt(DoubleToIntFunction mapper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public LongStream mapToLong(DoubleToLongFunction mapper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public DoubleStream flatMap(DoubleFunction<? extends DoubleStream> mapper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public DoubleStream distinct() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public DoubleStream sorted() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public DoubleStream peek(DoubleConsumer action) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public DoubleStream limit(long maxSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public DoubleStream skip(long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public DoubleStream takeWhile(DoublePredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public DoubleStream dropWhile(DoublePredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void forEach(DoubleConsumer action) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void forEachOrdered(DoubleConsumer action) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double[] toArray() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double reduce(double identity, DoubleBinaryOperator op) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OptionalDouble reduce(DoubleBinaryOperator op) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public <R> R collect(Supplier<R> supplier, ObjDoubleConsumer<R> accumulator, BiConsumer<R, R> combiner) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public double sum() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OptionalDouble min() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OptionalDouble max() {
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
    public DoubleSummaryStatistics summaryStatistics() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean anyMatch(DoublePredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean allMatch(DoublePredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean noneMatch(DoublePredicate predicate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OptionalDouble findFirst() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OptionalDouble findAny() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public Stream<Double> boxed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public OfDouble iterator() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public java.util.Spliterator.OfDouble spliterator() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
