package cluster

import (
	"github.com/fanyh/meshion/meshion"
	"github.com/fanyh/meshion/socket"
)

type clusterd struct {
	meshion.ActorBase
	cfg   config
	addrs Address

	lid    socket.ConnID
	agents map[socket.ConnID]meshion.Handle
}

type (
	address    Address
	upsertNode struct{ node, addr string }
	removeNode struct{ node string }
	getSender  struct{ node string }
)

func (c *clusterd) OnInit() error {
	if c.cfg.protocol == nil {
		c.cfg.protocol = GobProtocol
	}
	c.agents = map[socket.ConnID]meshion.Handle{}
	if c.cfg.listen == "" {
		return nil
	}
	sockCfg := c.cfg.sock
	sockCfg.Addr = c.cfg.listen
	lid, err := socket.Listen(sockCfg, c.cfg.protocol.ListenFramer(), c.Self())
	if err != nil {
		return err
	}
	c.lid = lid
	return nil
}

func (c *clusterd) OnMessage(m *meshion.Message) {
	switch v := m.Msg.(type) {
	case address:
		c.reload(Address(v))
		m.Ret(nil, nil)
	case upsertNode:
		c.upsert(v.node, v.addr)
	case removeNode:
		delete(c.addrs, v.node)
		c.killSender(v.node)
	case getSender:
		h, err := c.sender(v.node)
		m.Ret(h, err)
	default:
		Logger.Printf(" 未知消息类型 %T, 丢弃", m.Msg)
		m.Ret(nil, meshion.ErrNoService)
	}
}

func (c *clusterd) OnSocket(m *meshion.Message) {
	switch v := m.Msg.(type) {
	case socket.Open:
		h, err := meshion.New(&agent{conn: v.ID, protocol: c.cfg.protocol})
		if err != nil {
			Logger.Printf(" agent 建不起来, 断连: conn=%d err=%v", v.ID, err)
			socket.Close(v.ID)
			return
		}
		c.agents[v.ID] = h
	case socket.Data:
		h, ok := c.agents[v.ID]
		if !ok {
			return
		}
		if err := c.Send(h, v); err != nil {
			socket.Close(v.ID)
		}
	case socket.Closed:
		socket.Close(v.ID)
		h, ok := c.agents[v.ID]
		delete(c.agents, v.ID)
		if ok {
			_ = c.Send(h, v)
		}
	case socket.Error:
		Logger.Printf(" 入站监听异常收摊: lid=%d err=%v", v.ID, v.Err)
	}
}

// 入站连接事件只回 clusterd,它走后无人转投:须销毁全部 agent,否则是僵尸。
func (c *clusterd) OnRelease() error {
	if c.lid != 0 {
		socket.Close(c.lid)
	}
	for _, h := range c.agents {
		meshion.Kill(h)
	}
	return nil
}

func (c *clusterd) reload(next Address) {
	for node, addr := range c.addrs {
		if next[node] != addr {
			c.killSender(node)
		}
	}
	c.addrs = make(Address, len(next))
	for node, addr := range next {
		c.addrs[node] = addr
	}
}

func (c *clusterd) upsert(node, addr string) {
	if c.addrs[node] == addr {
		return
	}
	c.addrs[node] = addr
	c.killSender(node)
}

func (c *clusterd) sender(node string) (meshion.Handle, error) {
	alias := senderPrefix + node
	if h, ok := meshion.Query(alias); ok {
		return h, nil
	}
	addr, ok := c.addrs[node]
	if !ok {
		Logger.Printf(" 地址表里没有该节点: node=%s", node)
		return 0, meshion.ErrNoService
	}
	h, err := meshion.New(&sender{node: node, addr: addr, cfg: c.cfg})
	if err != nil {
		Logger.Printf(" sender 建不起来: node=%s addr=%s err=%v", node, addr, err)
		return 0, meshion.ErrNoService
	}
	if err := meshion.Alias(h, alias); err != nil {
		Logger.Printf(" sender 绑名失败: node=%s err=%v", node, err)
		meshion.Kill(h)
		return 0, meshion.ErrNoService
	}
	return h, nil
}

func (c *clusterd) killSender(node string) {
	if h, ok := meshion.Query(senderPrefix + node); ok {
		meshion.Kill(h)
	}
}
