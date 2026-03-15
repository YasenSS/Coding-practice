package pool

import (
	"errors"
	"sync"
	"sync/atomic"
)

var ErrPoolClosed = errors.New("pool is closed")

type worker struct {
	task chan func()
}

type Pool struct {
	cap     int32
	running int32
	closed  int32
	workers []*worker
	mu      sync.Mutex
	cond    *sync.Cond
	wg      sync.WaitGroup
}

func NewPool(capacity int) *Pool {
	p := &Pool{cap: int32(capacity)}
	p.cond = sync.NewCond(&p.mu)
	return p
}

func (p *Pool) Submit(task func()) error {
	if atomic.LoadInt32(&p.closed) == 1 {
		return ErrPoolClosed
	}
	w := p.getWorker()
	w.task <- task
	return nil
}

func (p *Pool) getWorker() *worker {
	p.mu.Lock()
	defer p.mu.Unlock()

	// 1. 优先复用空闲 worker
	if n := len(p.workers); n > 0 {
		w := p.workers[n-1]
		p.workers = p.workers[:n-1]
		return w
	}
	// 2. 未达上限则新建 worker
	if atomic.LoadInt32(&p.running) < p.cap {
		w := &worker{task: make(chan func(), 1)}
		atomic.AddInt32(&p.running, 1)
		p.wg.Add(1)
		go p.runWorker(w)
		return w
	}
	// 3. 池满，阻塞等待空闲 worker
	for len(p.workers) == 0 {
		p.cond.Wait()
	}
	n := len(p.workers)
	w := p.workers[n-1]
	p.workers = p.workers[:n-1]
	return w
}

func (p *Pool) runWorker(w *worker) {
	defer p.wg.Done()
	for t := range w.task {
		t()
		p.putWorker(w)
	}
}

func (p *Pool) putWorker(w *worker) {
	p.mu.Lock()
	p.workers = append(p.workers, w)
	p.cond.Signal()
	p.mu.Unlock()
}

func (p *Pool) Running() int {
	return int(atomic.LoadInt32(&p.running))
}

func (p *Pool) Close() {
	atomic.StoreInt32(&p.closed, 1)
	p.mu.Lock()
	for int32(len(p.workers)) < atomic.LoadInt32(&p.running) {
		p.cond.Wait()
	}
	for _, w := range p.workers {
		close(w.task)
	}
	p.workers = nil
	p.mu.Unlock()
	p.wg.Wait()
}
