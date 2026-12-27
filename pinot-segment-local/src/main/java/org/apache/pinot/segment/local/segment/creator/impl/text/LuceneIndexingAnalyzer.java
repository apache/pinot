/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pinot.segment.local.segment.creator.impl.text;

import java.io.IOException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeoutException;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.AnalyzerWrapper;
import org.apache.lucene.analysis.TokenFilter;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.util.BytesRefHash.MaxBytesLengthExceededException;


/// Analyzer for the index writer of a Lucene text index. It analyzes values the same way as the analyzer it wraps, and
/// throws a failure of that analyzer as an [AnalyzerFailureException], so that [#isRejectedDocument] can tell the
/// failure apart from one Lucene throws after it has added a document. It owns the analyzer it wraps, and closes it.
///
/// Like any Lucene analyzer, it can be shared by threads.
final class LuceneIndexingAnalyzer extends AnalyzerWrapper {
  private final Analyzer _analyzer;

  LuceneIndexingAnalyzer(Analyzer analyzer) {
    super(analyzer.getReuseStrategy());
    _analyzer = analyzer;
  }

  /// Returns whether `failure`, thrown by `IndexWriter.addDocument` on a writer that analyzes with a
  /// [LuceneIndexingAnalyzer], means that Lucene rejected the document before adding it: for a term longer than Lucene
  /// allows, or for a failure of the analyzer. The index writer stays open after such a failure. Any other failure can
  /// also come after Lucene added the document, as flushes and merges run inside `addDocument`.
  static boolean isRejectedDocument(Exception failure) {
    return failure instanceof AnalyzerFailureException
        || (failure instanceof IllegalArgumentException
            && failure.getCause() instanceof MaxBytesLengthExceededException);
  }

  /// Returns whether a rejection of a document (see [#isRejectedDocument]) comes from I/O, an interruption, a
  /// cancellation or a timeout in the analyzer, directly or as the cause of another exception. Such a failure says
  /// nothing about the value, and analyzing the value again can succeed. Any other rejection is taken to come from the
  /// value.
  static boolean isTransientFailure(Exception failure) {
    for (Throwable throwable : ExceptionUtils.getThrowableList(failure)) {
      if (throwable instanceof IOException
          || throwable instanceof InterruptedException
          || throwable instanceof CancellationException
          || throwable instanceof TimeoutException) {
        return true;
      }
    }
    return false;
  }

  /// Returns the analyzer it wraps.
  Analyzer getDelegate() {
    return _analyzer;
  }

  @Override
  protected Analyzer getWrappedAnalyzer(String fieldName) {
    return _analyzer;
  }

  @Override
  protected TokenStreamComponents wrapComponents(String fieldName, TokenStreamComponents components) {
    return new TokenStreamComponents(components.getSource(), new FailureMarkingFilter(components.getTokenStream()));
  }

  @Override
  public void close() {
    super.close();
    _analyzer.close();
  }

  /// Rethrows a failure of the token stream it wraps as an [AnalyzerFailureException].
  private static final class FailureMarkingFilter extends TokenFilter {
    FailureMarkingFilter(TokenStream input) {
      super(input);
    }

    @Override
    public boolean incrementToken() {
      try {
        return input.incrementToken();
      } catch (IOException | RuntimeException e) {
        throw new AnalyzerFailureException(e);
      }
    }

    @Override
    public void reset() {
      try {
        super.reset();
      } catch (IOException | RuntimeException e) {
        throw new AnalyzerFailureException(e);
      }
    }

    @Override
    public void end() {
      try {
        super.end();
      } catch (IOException | RuntimeException e) {
        throw new AnalyzerFailureException(e);
      }
    }

    @Override
    public void close() {
      try {
        super.close();
      } catch (IOException | RuntimeException e) {
        throw new AnalyzerFailureException(e);
      }
    }
  }

  /// Thrown for a failure of the wrapped analyzer, which is its cause. The cause holds the stack trace, so this
  /// exception records none of its own.
  private static final class AnalyzerFailureException extends RuntimeException {
    AnalyzerFailureException(Exception cause) {
      super(cause.toString(), cause, true, false);
    }
  }
}
