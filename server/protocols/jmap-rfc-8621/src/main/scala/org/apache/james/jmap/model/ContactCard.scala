package org.apache.james.jmap.model

import org.apache.james.jmap.core.Id.Id
import org.apache.james.jmap.core.{AccountId, Id, UTCDate}
import org.apache.james.jmap.method.WithAccountId
import play.api.libs.json._

case class ContactCardId(id: Id)

object ContactCardId {
  implicit val writes: Writes[ContactCardId] =
    id => JsString(id.id.value)

  implicit val reads: Reads[ContactCardId] = {
    case JsString(value) =>
      Id.validate(value).fold(
        error => JsError(error.getMessage),
        id => JsSuccess(ContactCardId(id))
      )
    case _ => JsError("Invalid ContactCardId")
  }

  implicit val format: Format[ContactCardId] = Format(reads, writes)
}

// Simple Contact Card Model
case class ContactCard(
                        id: ContactCardId,
                        addressBookId: Option[String] = None,
                        name: Option[String] = None,
                        fullName: Option[String] = None,
                        emails: Option[List[ContactEmail]] = None,
                        phones: Option[List[ContactPhone]] = None,
                        addresses: Option[List[ContactAddress]] = None,
                        organization: Option[String] = None,
                        jobTitle: Option[String] = None,
                        notes: Option[String] = None,
                        created: Option[UTCDate] = None,
                        updated: Option[UTCDate] = None
                      )

case class ContactEmail(
                         emailAddress: String,
                         label: Option[String] = None,
                         isDefault: Option[Boolean] = None
                       )

case class ContactPhone(
                         phoneNumber: String,
                         label: Option[String] = None,
                         isDefault: Option[Boolean] = None
                       )

case class ContactAddress(
                           street: Option[String] = None,
                           city: Option[String] = None,
                           region: Option[String] = None,
                           postcode: Option[String] = None,
                           country: Option[String] = None,
                           label: Option[String] = None
                         )

object ContactCard {
  implicit val emailFormat: Format[ContactEmail] = Json.format[ContactEmail]
  implicit val phoneFormat: Format[ContactPhone] = Json.format[ContactPhone]
  implicit val addressFormat: Format[ContactAddress] = Json.format[ContactAddress]

  // UTCDate format
  implicit val utcDateWrites: Writes[UTCDate] =
    utcDate => JsString(utcDate.asUTC.format(java.time.format.DateTimeFormatter.ISO_INSTANT))

  implicit val utcDateReads: Reads[UTCDate] = {
    case JsString(value) =>
      try {
        val instant = java.time.Instant.parse(value)
        val zonedDateTime = java.time.ZonedDateTime.ofInstant(instant, java.time.ZoneId.of("UTC"))
        JsSuccess(UTCDate(zonedDateTime))
      } catch {
        case e: Exception => JsError(s"Invalid UTC date: ${e.getMessage}")
      }
    case _ => JsError("Expected string for UTCDate")
  }

  implicit val utcDateFormat: Format[UTCDate] = Format(utcDateReads, utcDateWrites)
  implicit val contactCardFormat: Format[ContactCard] = Json.format[ContactCard]
}

// AccountId formats - shared across all request/response objects
object AccountIdFormats {
  implicit val accountIdWrites: Writes[AccountId] =
    accountId => JsString(accountId.id.value)

  implicit val accountIdReads: Reads[AccountId] = {
    case JsString(value) =>
      Id.validate(value).fold(
        error => JsError(error.getMessage),
        id => JsSuccess(AccountId(id))
      )
    case _ => JsError("Invalid AccountId")
  }

  implicit val accountIdFormat: Format[AccountId] = Format(accountIdReads, accountIdWrites)
}

// Request/Response objects - MUST extend WithAccountId
case class ContactCardGetRequest(
                                  accountId: AccountId,
                                  ids: Option[List[ContactCardId]] = None,
                                  properties: Option[List[String]] = None
                                ) extends WithAccountId

case class ContactCardGetResponse(
                                   accountId: AccountId,
                                   state: String,
                                   list: List[ContactCard],
                                   notFound: List[ContactCardId]
                                 )

case class ContactCardQueryRequest(
                                    accountId: AccountId,
                                    filter: Option[JsObject] = None,
                                    sort: Option[List[JsObject]] = None,
                                    position: Option[Int] = None,
                                    limit: Option[Int] = None
                                  ) extends WithAccountId

case class ContactCardQueryResponse(
                                     accountId: AccountId,
                                     queryState: String,
                                     canCalculateChanges: Boolean,
                                     position: Int,
                                     ids: List[ContactCardId],
                                     total: Option[Int] = None,
                                     limit: Option[Int] = None
                                   )

object ContactCardGetRequest {
  import AccountIdFormats._
  import ContactCard.contactCardFormat
  implicit val format: Format[ContactCardGetRequest] = Json.format[ContactCardGetRequest]
}

object ContactCardGetResponse {
  import AccountIdFormats._
  import ContactCard.contactCardFormat

  // Explicit OWrites for JsObject conversion
  implicit val owrites: OWrites[ContactCardGetResponse] = Json.writes[ContactCardGetResponse]
  implicit val format: Format[ContactCardGetResponse] = Json.format[ContactCardGetResponse]
}

object ContactCardQueryRequest {
  import AccountIdFormats._
  implicit val format: Format[ContactCardQueryRequest] = Json.format[ContactCardQueryRequest]
}

object ContactCardQueryResponse {
  import AccountIdFormats._

  // Explicit OWrites for JsObject conversion
  implicit val owrites: OWrites[ContactCardQueryResponse] = Json.writes[ContactCardQueryResponse]
  implicit val format: Format[ContactCardQueryResponse] = Json.format[ContactCardQueryResponse]
}