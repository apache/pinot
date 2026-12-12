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
package org.apache.pinot.segment.local.segment.index.readers.text;

import java.io.IOException;
import java.util.Arrays;
import java.util.Random;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.analysis.tokenattributes.PositionIncrementAttribute;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.PhraseQuery;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;


/// Checks exact phrase-filter membership against an independent Lucene scorer over multiple local leaves.
public class PositionTermTest {
  private static final String FIELD = "body";
  private static final String[] WORDS = {"alpha", "beta", "gamma", "delta"};

  @Test
  public void testOffsetsSynonymsSlopAndRepeatedTerms()
      throws IOException {
    try (var directory = new ByteBuffersDirectory();
        var analyzer = new StandardAnalyzer();
        var writer = new IndexWriter(directory, new IndexWriterConfig(analyzer))) {
      var random = new Random(4801793);
      for (int doc = 0; doc < 96; doc++) {
        int length = 5 + random.nextInt(20);
        String[] tokens = new String[length];
        int[] steps = new int[length];
        for (int i = 0; i < length; i++) {
          tokens[i] = WORDS[random.nextInt(WORDS.length)];
          steps[i] = i == 0 ? 1 : random.nextInt(4);
        }
        var document = new Document();
        try (var stream = new TokenStream() {
          private final CharTermAttribute _token = addAttribute(CharTermAttribute.class);
          private final PositionIncrementAttribute _step = addAttribute(PositionIncrementAttribute.class);
          private int _i;

          @Override
          public boolean incrementToken() {
            if (_i == length) {
              return false;
            }
            clearAttributes();
            _token.append(tokens[_i]);
            _step.setPositionIncrement(steps[_i++]);
            return true;
          }
        }) {
          document.add(new TextField(FIELD, stream));
          document.add(new StringField("id", "alpha", Field.Store.NO));
          writer.addDocument(document);
        }
        if (doc % 25 == 0) {
          writer.commit();
        }
      }
      try (var reader = DirectoryReader.open(writer)) {
        var searcher = new IndexSearcher(reader);
        var index = new ImmutableTermPostings(reader, 4 * 1024 * 1024);
        for (int t = 0; t < 450; t++) {
          int length = 2 + random.nextInt(5);
          int slop = length == 2 ? random.nextInt(9) : 0;
          var query = new PhraseQuery.Builder().setSlop(slop);
          int offset = 0;
          String first = WORDS[random.nextInt(WORDS.length)];
          query.add(new Term(FIELD, first), offset);
          for (int i = 1; i < length; i++) {
            String token = WORDS[random.nextInt(WORDS.length)];
            if (slop > 0 && first.equals(token)) {
              token = first.equals(WORDS[0]) ? WORDS[1] : WORDS[0];
            }
            offset += 1 + random.nextInt(3);
            query.add(new Term(FIELD, token), offset);
          }
          var phrase = query.build();
          var actual = index.match(phrase);
          assertNotNull(actual, phrase.toString());
          int[] expected = Arrays.stream(searcher.search(phrase, reader.maxDoc()).scoreDocs)
              .mapToInt(hit -> hit.doc).sorted().toArray();
          assertEquals(actual.toArray(), expected, phrase.toString());
          assertEquals(index.count(phrase), expected.length, phrase.toString());
        }
        assertNull(index.match(new PhraseQuery(2, FIELD, "alpha", "alpha")));
        assertNull(index.match(new PhraseQuery(2, FIELD, "alpha", "beta", "gamma")));
        assertNull(index.match(new PhraseQuery(0, "id", "alpha", "beta")));
        assertNull(new ImmutableTermPostings(reader, 1).match(new PhraseQuery(0, FIELD, "alpha", "beta")));
      }
    }
  }
}
