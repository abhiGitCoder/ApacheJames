package org.apache.james.jmap.method

import org.apache.james.jmap.core.{AccountId, Id}
import org.apache.james.jmap.model._
import reactor.core.scala.publisher.{SFlux, SMono}

import java.util.UUID
import scala.collection.mutable

trait ContactCardRepository {
  def getContacts(accountId: AccountId, ids: Option[List[ContactCardId]]): SMono[List[ContactCard]]
  def queryContacts(accountId: AccountId, filter: Option[String]): SMono[List[ContactCardId]]
  def createContact(accountId: AccountId, contact: ContactCard): SMono[ContactCard]
  def updateContact(accountId: AccountId, contactId: ContactCardId, updates: ContactCard): SMono[ContactCard]
  def deleteContact(accountId: AccountId, contactId: ContactCardId): SMono[Unit]
}

// Static/Dummy Implementation - Returns hardcoded contacts
class StaticContactCardRepository extends ContactCardRepository {

  // Dummy static contacts - these will be returned for any account
  private def getStaticContacts: List[ContactCard] = List(
    ContactCard(
      id = ContactCardId(Id.validate("contact-001").toOption.get),
      name = Some("John Doe"),
      fullName = Some("John Michael Doe"),
      emails = Some(List(
        ContactEmail("john.doe@example.com", Some("work"), Some(true)),
        ContactEmail("john.personal@gmail.com", Some("personal"), Some(false))
      )),
      phones = Some(List(
        ContactPhone("+1-555-0100", Some("work"), Some(true)),
        ContactPhone("+1-555-0101", Some("mobile"), Some(false))
      )),
      addresses = Some(List(
        ContactAddress(
          street = Some("123 Main St"),
          city = Some("San Francisco"),
          region = Some("CA"),
          postcode = Some("94105"),
          country = Some("USA"),
          label = Some("work")
        )
      )),
      organization = Some("Acme Corp"),
      jobTitle = Some("Software Engineer"),
      notes = Some("Contact from project team")
    ),
    ContactCard(
      id = ContactCardId(Id.validate("contact-002").toOption.get),
      name = Some("Jane Smith"),
      fullName = Some("Jane Elizabeth Smith"),
      emails = Some(List(
        ContactEmail("jane.smith@example.com", Some("work"), Some(true))
      )),
      phones = Some(List(
        ContactPhone("+1-555-0200", Some("work"), Some(true))
      )),
      organization = Some("Tech Solutions Inc"),
      jobTitle = Some("Product Manager"),
      notes = Some("Product team lead")
    ),
    ContactCard(
      id = ContactCardId(Id.validate("contact-003").toOption.get),
      name = Some("Bob Johnson"),
      fullName = Some("Robert Johnson"),
      emails = Some(List(
        ContactEmail("bob.j@company.com", Some("work"), Some(true)),
        ContactEmail("bobby@personal.com", Some("personal"), Some(false))
      )),
      phones = Some(List(
        ContactPhone("+1-555-0300", Some("mobile"), Some(true))
      )),
      organization = Some("StartupXYZ"),
      jobTitle = Some("CTO"),
      notes = Some("Technical advisor")
    ),
    ContactCard(
      id = ContactCardId(Id.validate("contact-004").toOption.get),
      name = Some("Alice Williams"),
      fullName = Some("Alice Marie Williams"),
      emails = Some(List(
        ContactEmail("alice.w@corp.com", Some("work"), Some(true))
      )),
      phones = Some(List(
        ContactPhone("+1-555-0400", Some("work"), Some(true)),
        ContactPhone("+1-555-0401", Some("home"), Some(false))
      )),
      addresses = Some(List(
        ContactAddress(
          street = Some("456 Oak Ave"),
          city = Some("New York"),
          region = Some("NY"),
          postcode = Some("10001"),
          country = Some("USA"),
          label = Some("home")
        )
      )),
      organization = Some("Global Industries"),
      jobTitle = Some("VP of Sales")
    ),
    ContactCard(
      id = ContactCardId(Id.validate("contact-005").toOption.get),
      name = Some("Charlie Brown"),
      fullName = Some("Charles Brown"),
      emails = Some(List(
        ContactEmail("charlie@email.com", Some("personal"), Some(true))
      )),
      phones = Some(List(
        ContactPhone("+1-555-0500", Some("mobile"), Some(true))
      )),
      notes = Some("Friend from college")
    )
  )

  override def getContacts(accountId: AccountId, ids: Option[List[ContactCardId]]): SMono[List[ContactCard]] = {
    val allContacts = getStaticContacts

    val filteredContacts = ids match {
      case Some(requestedIds) =>
        val idSet = requestedIds.map(_.id.value).toSet
        allContacts.filter(c => idSet.contains(c.id.id.value))
      case None => allContacts
    }

    SMono.just(filteredContacts)
  }

  override def queryContacts(accountId: AccountId, filter: Option[String]): SMono[List[ContactCardId]] = {
    val allContacts = getStaticContacts
    SMono.just(allContacts.map(_.id))
  }

  override def createContact(accountId: AccountId, contact: ContactCard): SMono[ContactCard] = {
    val newContact = contact.copy(id = ContactCardId(Id.validate(UUID.randomUUID().toString).toOption.get))
    SMono.just(newContact)
  }

  override def updateContact(accountId: AccountId, contactId: ContactCardId, updates: ContactCard): SMono[ContactCard] = {
    SMono.just(updates)
  }

  override def deleteContact(accountId: AccountId, contactId: ContactCardId): SMono[Unit] = {
    SMono.just(())
  }
}