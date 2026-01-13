package org.apache.james.jmap.model

import org.apache.james.jmap.core.AccountId
import org.apache.james.jmap.method.WithAccountId
import play.api.libs.json._
import org.apache.james.jmap.model.AccountIdFormats._

// ===================================
// PARTICIPANT MODEL (NEW!)
// ===================================

case class Participant(
                        email: String,
                        name: Option[String] = None,
                        role: String = "attendee",           // "organizer", "attendee", "optional"
                        rsvpStatus: String = "needs-action"  // "accepted", "declined", "tentative", "needs-action"
                      )

object Participant {
  implicit val format: Format[Participant] = Json.format[Participant]
}

// ===================================
// CALENDAR IDs
// ===================================

case class CalendarId(value: String) {
  def serialize: String = value
}

object CalendarId {
  implicit val format: Format[CalendarId] = new Format[CalendarId] {
    override def reads(json: JsValue): JsResult[CalendarId] = json match {
      case JsString(value) => JsSuccess(CalendarId(value))
      case _ => JsError("CalendarId must be a string")
    }
    override def writes(id: CalendarId): JsValue = JsString(id.value)
  }
}

case class CalendarEventId(value: String) {
  def serialize: String = value
}

object CalendarEventId {
  implicit val format: Format[CalendarEventId] = new Format[CalendarEventId] {
    override def reads(json: JsValue): JsResult[CalendarEventId] = json match {
      case JsString(value) => JsSuccess(CalendarEventId(value))
      case _ => JsError("CalendarEventId must be a string")
    }
    override def writes(id: CalendarEventId): JsValue = JsString(id.value)
  }
}

// ===================================
// CALENDAR
// ===================================

case class Calendar(
                     id: CalendarId,
                     name: Option[String],
                     description: Option[String],
                     color: Option[String]
                   )

object Calendar {
  implicit val writes: OWrites[Calendar] = Json.writes[Calendar]
}

// ===================================
// CALENDAR EVENT (WITH PARTICIPANTS!)
// ===================================

case class CalendarEvent(
                          id: CalendarEventId,
                          calendarId: CalendarId,
                          title: Option[String],
                          description: Option[String],
                          location: Option[String],
                          organizerEmail: String,
                          participants: List[Participant] = List.empty,  // ✅ NEW! (with default)
                          startTime: Option[String] = None,              // ✅ NEW!
                          endTime: Option[String] = None                 // ✅ NEW!
                        )

object CalendarEvent {
  // Custom writes to handle all fields including new ones
  implicit val writes: OWrites[CalendarEvent] = new OWrites[CalendarEvent] {
    def writes(event: CalendarEvent): JsObject = {
      Json.obj(
        "id" -> event.id,
        "calendarId" -> event.calendarId,
        "title" -> event.title,
        "description" -> event.description,
        "location" -> event.location,
        "organizerEmail" -> event.organizerEmail,
        "participants" -> event.participants,
        "startTime" -> event.startTime,
        "endTime" -> event.endTime
      )
    }
  }

  // Custom reads that handles both old format (no participants) and new format (with participants)
  implicit val reads: Reads[CalendarEvent] = new Reads[CalendarEvent] {
    def reads(json: JsValue): JsResult[CalendarEvent] = {
      for {
        id <- (json \ "id").validateOpt[CalendarEventId].map(_.getOrElse(CalendarEventId("new")))
        calendarId <- (json \ "calendarId").validate[CalendarId]
        title <- (json \ "title").validateOpt[String]
        description <- (json \ "description").validateOpt[String]
        location <- (json \ "location").validateOpt[String]
        organizerEmail <- (json \ "organizerEmail").validate[String]
        participants <- (json \ "participants").validateOpt[List[Participant]].map(_.getOrElse(List.empty))
        startTime <- (json \ "startTime").validateOpt[String]
        endTime <- (json \ "endTime").validateOpt[String]
      } yield CalendarEvent(id, calendarId, title, description, location, organizerEmail, participants, startTime, endTime)
    }
  }
}

// ===================================
// CALENDAR/GET
// ===================================

case class CalendarGetRequest(
                               accountId: AccountId,
                               ids: Option[List[CalendarId]] = None
                             ) extends WithAccountId

object CalendarGetRequest {
  implicit val reads: Reads[CalendarGetRequest] = Json.reads[CalendarGetRequest]
}

case class CalendarGetResponse(
                                accountId: AccountId,
                                state: String,
                                list: List[Calendar],
                                notFound: List[CalendarId]
                              )

object CalendarGetResponse {
  implicit val writes: OWrites[CalendarGetResponse] = Json.writes[CalendarGetResponse]
}

// ===================================
// CALENDAR PARTICIPANT (Keep for compatibility)
// ===================================

case class CalendarParticipant(
                                email: String,
                                name: Option[String],
                                role: String,
                                participationStatus: String
                              )

object CalendarParticipant {
  implicit val writes: OWrites[CalendarParticipant] = Json.writes[CalendarParticipant]
}

// ===================================
// CALENDAREVENT/QUERY
// ===================================

case class CalendarEventQueryRequest(
                                      accountId: AccountId,
                                      filter: Option[JsObject] = None
                                    ) extends WithAccountId

object CalendarEventQueryRequest {
  implicit val reads: Reads[CalendarEventQueryRequest] = Json.reads[CalendarEventQueryRequest]
}

case class CalendarEventQueryResponse(
                                       accountId: AccountId,
                                       queryState: String,
                                       canCalculateChanges: Boolean,
                                       position: Int,
                                       ids: List[CalendarEventId]
                                     )

object CalendarEventQueryResponse {
  implicit val writes: OWrites[CalendarEventQueryResponse] = Json.writes[CalendarEventQueryResponse]
}

// ===================================
// CALENDAREVENT/GET
// ===================================

case class CalendarEventGetRequest(
                                    accountId: AccountId,
                                    ids: Option[List[CalendarEventId]] = None
                                  ) extends WithAccountId

object CalendarEventGetRequest {
  implicit val reads: Reads[CalendarEventGetRequest] = Json.reads[CalendarEventGetRequest]
}

case class CalendarEventGetResponse(
                                     accountId: AccountId,
                                     state: String,
                                     list: List[CalendarEvent],
                                     notFound: List[CalendarEventId]
                                   )

object CalendarEventGetResponse {
  implicit val writes: OWrites[CalendarEventGetResponse] = Json.writes[CalendarEventGetResponse]
}