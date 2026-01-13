/** ************************************************************** Licensed to
 * the Apache Software Foundation (ASF) under one * or more contributor license
 * agreements. See the NOTICE file * distributed with this work for additional
 * information * regarding copyright ownership. The ASF licenses this file * to
 * you under the Apache License, Version 2.0 (the * "License"); you may not use
 * this file except in compliance * with the License. You may obtain a copy of
 * the License at * * http://www.apache.org/licenses/LICENSE-2.0 * * Unless
 * required by applicable law or agreed to in writing, * software distributed
 * under the License is distributed on an * "AS IS" BASIS, WITHOUT WARRANTIES
 * OR CONDITIONS OF ANY * KIND, either express or implied. See the License for
 * the * specific language governing permissions and limitations * under the
 * License. *
 */

package org.apache.james.jmap.core

import org.apache.james.core.Username
import org.apache.james.jmap.core.CapabilityIdentifier.CapabilityIdentifier
import play.api.libs.json.{JsObject, Json}

//case class ContactsCapabilityProperties() extends CapabilityProperties {
//  override def jsonify(): JsObject = Json.obj()
//}


/**
 * Properties advertised in /jmap/session for contacts
 */
case class ContactsCapabilityProperties() extends CapabilityProperties {
  override def jsonify(): JsObject = Json.obj(
    "supportedMethods" -> Json.arr(
      "ContactCard/get",
      "ContactCard/query"
    ),
    "maxSizeContactCard" -> (1024 * 1024),
    "maxContactsPerGet" -> 500
  )
}

/**
 * Capability factory for JMAP Contacts
 */
object ContactsCapabilityFactory extends CapabilityFactory {

  override def create(
                       urlPrefixes: UrlPrefixes,
                       username: Username
                     ): Capability =
    new Capability {
      override val identifier: CapabilityIdentifier =
        CapabilityIdentifier.JMAP_CONTACTS

      override val properties: CapabilityProperties =
        ContactsCapabilityProperties()
    }

  override def id(): CapabilityIdentifier =
    CapabilityIdentifier.JMAP_CONTACTS
}
