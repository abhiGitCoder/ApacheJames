package org.apache.james.jmap.core

import eu.timepit.refined.auto._
import org.apache.james.jmap.core.CapabilityIdentifier.CapabilityIdentifier
import org.apache.james.core.Username
import play.api.libs.json.{JsObject, Json, OWrites}

case class CalendarsCapabilityProperties(
                                          maxCalendarsPerUser: Long = 10,
                                          maxEventsPerCalendar: Long = 1000
                                        ) extends CapabilityProperties {
  override def jsonify(): JsObject = {
    Json.obj(
      "maxCalendarsPerUser" -> maxCalendarsPerUser,
      "maxEventsPerCalendar" -> maxEventsPerCalendar
    )
  }
}

object CalendarsCapabilityProperties {
  implicit val writes: OWrites[CalendarsCapabilityProperties] = Json.writes[CalendarsCapabilityProperties]
}

case class CalendarsCapability(props: CalendarsCapabilityProperties = CalendarsCapabilityProperties()) extends Capability {
  val identifier: CapabilityIdentifier = CalendarsCapability.identifier

  // Override properties() method to return CapabilityProperties
  override def properties(): CapabilityProperties = props

  def asJson: JsObject = Json.toJsObject(props)
}

object CalendarsCapability {
  val identifier: CapabilityIdentifier = "urn:ietf:params:jmap:calendars"
}

object CalendarsCapabilityFactory extends CapabilityFactory {
  override def create(urlPrefixes: UrlPrefixes, username: Username): Capability =
    CalendarsCapability()

  override def id(): CapabilityIdentifier = CalendarsCapability.identifier
}