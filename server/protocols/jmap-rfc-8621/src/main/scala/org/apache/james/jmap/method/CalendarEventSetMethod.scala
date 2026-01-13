package org.apache.james.jmap.method

import eu.timepit.refined.auto._
import jakarta.inject.Inject
import org.apache.james.jmap.core.CapabilityIdentifier.CapabilityIdentifier
import org.apache.james.jmap.core.Invocation.{Arguments, MethodName}
import org.apache.james.jmap.core.SetError.SetErrorDescription
import org.apache.james.jmap.core.{AccountId, CalendarsCapability, Invocation, SessionTranslator, SetError}
import org.apache.james.jmap.model._
import org.apache.james.jmap.routes.{ProcessingContext, SessionSupplier}
import org.apache.james.mailbox.MailboxSession
import org.apache.james.metrics.api.MetricFactory
import org.slf4j.{Logger, LoggerFactory}
import play.api.libs.json._
import reactor.core.scala.publisher.{SFlux, SMono}

class CalendarEventSetMethod @Inject()(
                                        val metricFactory: MetricFactory,
                                        val sessionSupplier: SessionSupplier,
                                        val sessionTranslator: SessionTranslator,
                                        val repository: CalendarRepository,
                                        val emailService: CalendarEmailService
                                      ) extends MethodRequiringAccountId[CalendarEventSetRequest] {

  private val logger: Logger = LoggerFactory.getLogger(classOf[CalendarEventSetMethod])

  override val methodName: MethodName = MethodName("CalendarEvent/set")
  override val requiredCapabilities: Set[CapabilityIdentifier] = Set(CalendarsCapability.identifier)

  override def doProcess(
                          capabilities: Set[CapabilityIdentifier],
                          invocation: InvocationWithContext,
                          mailboxSession: MailboxSession,
                          request: CalendarEventSetRequest
                        ): SMono[InvocationWithContext] = {

    val accountId = request.accountId

    // Process creates - ASYNC - PASSING SESSION!
    val createResults: SMono[Map[String, Either[SetError, CalendarEvent]]] =
      request.create match {
        case Some(creates) =>
          SFlux.fromIterable(creates)
            .flatMap { case (clientId, event) =>
              SMono.fromCallable(() => repository.createEventSync(accountId, event, mailboxSession))
                .map { createdEvent =>
                  emailService.sendEventInvitation(createdEvent)
                  clientId -> Right(createdEvent)
                }
                .onErrorResume(e =>
                  SMono.just(clientId -> Left(SetError.serverFail(SetErrorDescription(e.getMessage))))
                )
            }
            .collectSeq()
            .map(_.toMap)
        case None => SMono.just(Map.empty)
      }

    // Process updates - ASYNC - WITH REMOVED PARTICIPANT DETECTION
    val updateResults: SMono[Map[CalendarEventId, Either[SetError, CalendarEvent]]] =
      request.update match {
        case Some(updates) =>
          SFlux.fromIterable(updates)
            .flatMap { case (eventId, patch) =>
              SMono.fromCallable(() => {
                  // ✅ Get old event to compare participants
                  val oldEvent = repository.getEventSync(accountId, eventId)
                  val updatedEvent = repository.updateEventSync(accountId, eventId, patch)
                  (oldEvent, updatedEvent)
                })
                .map { case (oldEventOpt, updatedEvent) =>
                  // ✅ Detect removed participants
                  oldEventOpt.foreach { oldEvent =>
                    val oldEmails = oldEvent.participants.map(_.email).toSet
                    val newEmails = updatedEvent.participants.map(_.email).toSet
                    val removedEmails = oldEmails -- newEmails

                    if (removedEmails.nonEmpty) {
                      val removedParticipants = oldEvent.participants.filter(p => removedEmails.contains(p.email))
                      logger.info(s"🚫 Detected ${removedParticipants.size} removed participant(s)")
                      emailService.sendRemovedParticipantNotification(updatedEvent, removedParticipants)
                    }
                  }

                  // Send update to remaining participants
                  emailService.sendEventUpdate(updatedEvent)
                  eventId -> Right(updatedEvent)
                }
                .onErrorResume(e =>
                  SMono.just(eventId -> Left(SetError.serverFail(SetErrorDescription(e.getMessage))))
                )
            }
            .collectSeq()
            .map(_.toMap)
        case None => SMono.just(Map.empty)
      }

    // Process destroys - ASYNC
    val destroyResults: SMono[Map[CalendarEventId, Either[SetError, Unit]]] =
      request.destroy match {
        case Some(destroys) =>
          SFlux.fromIterable(destroys)
            .flatMap { eventId =>
              SMono.fromCallable(() => {
                  val event = repository.getEventSync(accountId, eventId)
                  repository.deleteEventSync(accountId, eventId)
                  event
                })
                .map { eventOpt =>
                  eventOpt.foreach(emailService.sendEventCancellation)
                  eventId -> Right(())
                }
                .onErrorResume(e =>
                  SMono.just(eventId -> Left(SetError.serverFail(SetErrorDescription(e.getMessage))))
                )
            }
            .collectSeq()
            .map(_.toMap)
        case None => SMono.just(Map.empty)
      }

    // Combine all results
    for {
      creates <- createResults
      updates <- updateResults
      destroys <- destroyResults
    } yield {
      val response = CalendarEventSetResponse(
        accountId = accountId,
        created = if (creates.isEmpty) None else Some(creates.collect { case (id, Right(event)) => id -> event }),
        updated = if (updates.isEmpty) None else Some(updates.collect { case (id, Right(event)) => id.value -> event }),
        destroyed = if (destroys.isEmpty) None else Some(destroys.collect { case (id, Right(_)) => id.value }.toSet),
        notCreated = if (creates.isEmpty) None else Some(creates.collect { case (id, Left(error)) => id -> error }),
        notUpdated = if (updates.isEmpty) None else Some(updates.collect { case (id, Left(error)) => id.value -> error }),
        notDestroyed = if (destroys.isEmpty) None else Some(destroys.collect { case (id, Left(error)) => id.value -> error })
      )

      InvocationWithContext(
        invocation = Invocation(
          methodName = methodName,
          arguments = Arguments(Json.toJson(response).as[JsObject]),
          methodCallId = invocation.invocation.methodCallId
        ),
        processingContext = invocation.processingContext
      )
    }
  }

  override def getRequest(mailboxSession: MailboxSession, invocation: Invocation): Either[Exception, CalendarEventSetRequest] = {
    invocation.arguments.value.validate[CalendarEventSetRequest] match {
      case JsSuccess(request, _) => Right(request)
      case JsError(errors) => Left(new IllegalArgumentException(s"Invalid CalendarEvent/set request: $errors"))
    }
  }
}

// ===================================
// REQUEST/RESPONSE MODELS
// ===================================

case class CalendarEventSetRequest(
                                    accountId: AccountId,
                                    create: Option[Map[String, CalendarEvent]] = None,
                                    update: Option[Map[CalendarEventId, JsObject]] = None,
                                    destroy: Option[Set[CalendarEventId]] = None
                                  ) extends WithAccountId

object CalendarEventSetRequest {
  import AccountIdFormats._

  // ✅ FIXED: Manual reads for CalendarEvent WITH PARTICIPANTS!
  implicit val calendarEventReads: Reads[CalendarEvent] = (json: JsValue) => {
    for {
      id <- (json \ "id").validateOpt[String].map(_.map(CalendarEventId(_)).getOrElse(CalendarEventId("new")))
      calendarId <- (json \ "calendarId").validate[String].map(CalendarId(_))
      title <- (json \ "title").validateOpt[String]
      description <- (json \ "description").validateOpt[String]
      location <- (json \ "location").validateOpt[String]
      organizerEmail <- (json \ "organizerEmail").validate[String]
      participants <- (json \ "participants").validateOpt[List[Participant]].map(_.getOrElse(List.empty))  // ✅ NEW!
      startTime <- (json \ "startTime").validateOpt[String]  // ✅ NEW!
      endTime <- (json \ "endTime").validateOpt[String]      // ✅ NEW!
    } yield CalendarEvent(id, calendarId, title, description, location, organizerEmail, participants, startTime, endTime)
  }

  implicit val reads: Reads[CalendarEventSetRequest] = (json: JsValue) => {
    for {
      accountId <- (json \ "accountId").validate[AccountId]
      create <- (json \ "create").validateOpt[Map[String, CalendarEvent]]
      update <- (json \ "update").validateOpt[Map[String, JsObject]].map(_.map { m =>
        m.map { case (k, v) => CalendarEventId(k) -> v }
      })
      destroy <- (json \ "destroy").validateOpt[Set[String]].map(_.map(_.map(CalendarEventId(_))))
    } yield CalendarEventSetRequest(accountId, create, update, destroy)
  }
}

case class CalendarEventSetResponse(
                                     accountId: AccountId,
                                     created: Option[Map[String, CalendarEvent]] = None,
                                     updated: Option[Map[String, CalendarEvent]] = None,
                                     destroyed: Option[Set[String]] = None,
                                     notCreated: Option[Map[String, SetError]] = None,
                                     notUpdated: Option[Map[String, SetError]] = None,
                                     notDestroyed: Option[Map[String, SetError]] = None
                                   )

object CalendarEventSetResponse {
  import AccountIdFormats._

  // Manual writes for SetError
  implicit val setErrorWrites: Writes[SetError] = (error: SetError) => Json.obj(
    "type" -> error.`type`.value,
    "description" -> error.description.toString
  )

  implicit val writes: OWrites[CalendarEventSetResponse] = (response: CalendarEventSetResponse) => {
    Json.obj(
      "accountId" -> response.accountId,
      "created" -> response.created,
      "updated" -> response.updated,
      "destroyed" -> response.destroyed,
      "notCreated" -> response.notCreated,
      "notUpdated" -> response.notUpdated,
      "notDestroyed" -> response.notDestroyed
    )
  }
}