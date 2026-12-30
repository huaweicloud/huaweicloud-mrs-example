/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.sdk.nexmark.queries;

import java.util.Iterator;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.nexmark.NexmarkConfiguration;
import org.apache.beam.sdk.nexmark.model.Auction;
import org.apache.beam.sdk.nexmark.model.Event;
import org.apache.beam.sdk.nexmark.model.IdNameReserve;
import org.apache.beam.sdk.nexmark.model.Person;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.joda.time.Duration;

/**
 * Query 8, 'Monitor New Users'. PATCHED: tolerate multiple person rows per key
 * (take the first) instead of getOnly() which throws on non-singleton results.
 * Also counts/logs duplicate-person occurrences for diagnosis.
 */
public class Query8 extends NexmarkQueryTransform<IdNameReserve> {
  private final NexmarkConfiguration configuration;

  private static final Counter DUP_PERSON_COUNTER =
      Metrics.counter("Query8Fix", "duplicatePerson");

  public Query8(NexmarkConfiguration configuration) {
    super("Query8");
    this.configuration = configuration;
  }

  @Override
  public PCollection<IdNameReserve> expand(PCollection<Event> events) {
    PCollection<KV<Long, Person>> personsById =
        events
            .apply(NexmarkQueryUtil.JUST_NEW_PERSONS)
            .apply(
                "Query8.WindowPersons",
                Window.into(FixedWindows.of(Duration.standardSeconds(configuration.windowSizeSec))))
            .apply("PersonById", NexmarkQueryUtil.PERSON_BY_ID);

    PCollection<KV<Long, Auction>> auctionsBySeller =
        events
            .apply(NexmarkQueryUtil.JUST_NEW_AUCTIONS)
            .apply(
                "Query8.WindowAuctions",
                Window.into(FixedWindows.of(Duration.standardSeconds(configuration.windowSizeSec))))
            .apply("AuctionBySeller", NexmarkQueryUtil.AUCTION_BY_SELLER);

    return KeyedPCollectionTuple.of(NexmarkQueryUtil.PERSON_TAG, personsById)
        .and(NexmarkQueryUtil.AUCTION_TAG, auctionsBySeller)
        .apply(CoGroupByKey.create())
        .apply(
            name + ".Select",
            ParDo.of(
                new DoFn<KV<Long, CoGbkResult>, IdNameReserve>() {
                  @ProcessElement
                  public void processElement(ProcessContext c) {
                    // PATCH: take first person instead of getOnly (tolerate duplicates).
                    Iterable<Person> persons =
                        c.element().getValue().getAll(NexmarkQueryUtil.PERSON_TAG);
                    Iterator<Person> it = persons.iterator();
                    Person person = it.hasNext() ? it.next() : null;
                    if (person == null) {
                      return;
                    }
                    if (it.hasNext()) {
                      DUP_PERSON_COUNTER.inc();
                    }
                    for (Auction auction :
                        c.element().getValue().getAll(NexmarkQueryUtil.AUCTION_TAG)) {
                      c.output(new IdNameReserve(person.id, person.name, auction.reserve));
                    }
                  }
                }));
  }
}
