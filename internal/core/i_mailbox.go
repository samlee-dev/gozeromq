package core

// IMailbox is the interface to be implemented by mailbox.
type IMailbox interface {
	Send(cmd *Command)
	Recv(cmd *Command, timeout int) error
	Delete()
}

// mailboxSend and mailboxRecv call a mailbox through its concrete type. Called
// through the interface, the command would escape to the heap: one allocation
// per command, and there are commands for every batch of messages
// (CommandActivateRead, CommandActivateWrite).
func mailboxSend(m IMailbox, cmd *Command) {
	switch m := m.(type) {
	case *Mailbox:
		m.Send(cmd)
	case *MailboxSafe:
		m.Send(cmd)
	default:
		panic("unknown mailbox type")
	}
}

func mailboxRecv(m IMailbox, cmd *Command, timeout int) error {
	switch m := m.(type) {
	case *Mailbox:
		return m.Recv(cmd, timeout)
	case *MailboxSafe:
		return m.Recv(cmd, timeout)
	default:
		panic("unknown mailbox type")
	}
}
