package org.apache.james.jmap.method

import eu.timepit.refined.auto._
import jakarta.inject.Inject
import org.apache.james.jmap.core.CapabilityIdentifier.CapabilityIdentifier
import org.apache.james.jmap.core.Invocation.{Arguments, MethodName}
import org.apache.james.jmap.core.{AccountId, CalendarsCapability, Invocation, SessionTranslator}
import org.apache.james.jmap.json.ResponseSerializer
import org.apache.james.jmap.model.CalendarEventId
import org.apache.james.jmap.routes.SessionSupplier
import org.apache.james.mailbox.MailboxSession
import org.apache.james.metrics.api.MetricFactory
import org.slf4j.{Logger, LoggerFactory}
import play.api.libs.json._
import reactor.core.scala.publisher.SMono

/**
 * CalendarEvent/rsvp Method
 *
 * IMPORTANT: This method does NOT extend MethodRequiringAccountId
 * because RSVP is a cross-account operation - participants need to
 * update events stored in the organizer's account.
 *
 * Security: The method only allows users to update their OWN rsvpStatus,
 * verified by matching attendeeEmail with the authenticated user.
 */
class CalendarEventRSVPMethod @Inject()(
                                         val metricFactory: MetricFactory,
                                         val sessionSupplier: SessionSupplier,
                                         val sessionTranslator: SessionTranslator,
                                         val rsvpHandler: CalendarRSVPHandler
                                       ) extends Method {

  private val logger: Logger = LoggerFactory.getLogger(classOf[CalendarEventRSVPMethod])

  override val methodName: MethodName = MethodName("CalendarEvent/rsvp")
  override val requiredCapabilities: Set[CapabilityIdentifier] = Set(CalendarsCapability.identifier)

  override def process(
                        capabilities: Set[CapabilityIdentifier],
                        invocation: InvocationWithContext,
                        mailboxSession: MailboxSession
                      ): SMono[InvocationWithContext] = {

    // Parse request
    invocation.invocation.arguments.value.validate[CalendarEventRSVPRequest] match {
      case JsSuccess(request, _) =>
        processRSVP(invocation, mailboxSession, request)
      case JsError(errors) =>
        // Return error response
        val errorResponse = Json.obj(
          "type" -> "invalidArguments",
          "description" -> s"Invalid CalendarEvent/rsvp request: $errors"
        )
        SMono.just(InvocationWithContext(
          invocation = Invocation(
            methodName = MethodName("error"),
            arguments = Arguments(errorResponse),
            methodCallId = invocation.invocation.methodCallId
          ),
          processingContext = invocation.processingContext
        ))
    }
  }

  private def processRSVP(
                           invocation: InvocationWithContext,
                           mailboxSession: MailboxSession,
                           request: CalendarEventRSVPRequest
                         ): SMono[InvocationWithContext] = {

    val organizerAccountId = request.accountId
    val eventId = request.eventId
    val response = request.response
    val attendeeEmail = mailboxSession.getUser.asString()

    logger.info(s"📬 RSVP request: $attendeeEmail → $response for ${eventId.value} in account ${organizerAccountId.id.value}")

    SMono.fromCallable(() => {
      rsvpHandler.processRSVPResponse(organizerAccountId, eventId, attendeeEmail, response)
    }).map { result =>
      val responseJson = result match {
        case scala.util.Success(_) =>
          Json.obj(
            "accountId" -> organizerAccountId.id.value,
            "eventId" -> eventId.value,
            "status" -> "success",
            "message" -> s"RSVP recorded: $response"
          )
        case scala.util.Failure(e) =>
          Json.obj(
            "accountId" -> organizerAccountId.id.value,
            "eventId" -> eventId.value,
            "status" -> "error",
            "message" -> e.getMessage
          )
      }

      InvocationWithContext(
        invocation = Invocation(
          methodName = methodName,
          arguments = Arguments(responseJson.as[JsObject]),
          methodCallId = invocation.invocation.methodCallId
        ),
        processingContext = invocation.processingContext
      )
    }.onErrorResume { error =>
      logger.error(s"❌ RSVP error: ${error.getMessage}", error)
      val errorResponse = Json.obj(
        "type" -> "serverFail",
        "description" -> error.getMessage
      )
      SMono.just(InvocationWithContext(
        invocation = Invocation(
          methodName = MethodName("error"),
          arguments = Arguments(errorResponse),
          methodCallId = invocation.invocation.methodCallId
        ),
        processingContext = invocation.processingContext
      ))
    }
  }
}

// ===================================
// REQUEST MODEL
// ===================================

case class CalendarEventRSVPRequest(
                                     accountId: AccountId,
                                     eventId: CalendarEventId,
                                     response: String  // "accepted", "declined", or "tentative"
                                   )

object CalendarEventRSVPRequest {
  import org.apache.james.jmap.model.AccountIdFormats._

  implicit val reads: Reads[CalendarEventRSVPRequest] = (json: JsValue) => {
    for {
      accountId <- (json \ "accountId").validate[AccountId]
      eventId <- (json \ "eventId").validate[String].map(CalendarEventId(_))
      response <- (json \ "response").validate[String]
    } yield CalendarEventRSVPRequest(accountId, eventId, response)
  }
}