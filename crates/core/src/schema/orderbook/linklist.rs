use anyhow::Result;
use slab::Slab;
use std::{collections::HashMap, fmt, hash::Hash};

#[derive(Clone)]
struct Node<K, T> {
    key: K,
    value: T,
    next: Option<usize>,
    prev: Option<usize>,
}

impl<K, T> Node<K, T> {
    pub const fn new(key: K, value: T) -> Self {
        Self { key, value, next: None, prev: None }
    }
}

#[derive(Clone)]
pub struct LinkedList<K, T> {
    key_to_sid: HashMap<K, usize>,
    slab: Slab<Node<K, T>>,
    head: Option<usize>,
    tail: Option<usize>,
}

impl<K: Clone + Eq + Hash, T: Clone> Default for LinkedList<K, T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Clone + Eq + Hash, T: Clone> LinkedList<K, T> {
    pub fn new() -> Self {
        Self { key_to_sid: HashMap::new(), slab: Slab::new(), head: None, tail: None }
    }

    pub fn push_back(&mut self, key: K, value: T) -> bool {
        if self.key_to_sid.contains_key(&key) {
            false
        } else {
            let node = Node::new(key.clone(), value);
            let sid = self.slab.insert(node);
            self.key_to_sid.insert(key, sid);
            match self.tail {
                None => {
                    self.head = Some(sid);
                    self.tail = Some(sid);
                }
                Some(t) => {
                    let tail_order = &mut self.slab[t];
                    tail_order.next = Some(sid);
                    let new_order = &mut self.slab[sid];
                    new_order.prev = Some(t);
                    self.tail = Some(sid);
                }
            }
            true
        }
    }

    pub const fn is_empty(&self) -> bool {
        self.head.is_none()
    }

    pub fn len(&self) -> usize {
        self.key_to_sid.len()
    }

    pub fn contains_key(&self, key: &K) -> bool {
        self.key_to_sid.contains_key(key)
    }

    pub fn get(&self, key: &K) -> Option<&T> {
        self.key_to_sid.get(key).map(|&sid| &self.slab[sid].value)
    }

    pub fn front(&self) -> Option<&T> {
        self.head.map(|h| &self.slab[h].value)
    }

    pub fn back(&self) -> Option<&T> {
        self.tail.map(|t| &self.slab[t].value)
    }

    pub fn clear(&mut self) {
        self.key_to_sid.clear();
        self.slab.clear();
        self.head = None;
        self.tail = None;
    }

    pub fn head_value_ref_mut_unsafe(&mut self) -> Option<&mut T> {
        self.head.as_ref().map(|&h| &mut self.slab[h].value)
    }

    pub fn remove_front(&mut self) -> Result<()> {
        if let Some(h) = self.head {
            let new_head = {
                let head_order = self.slab.remove(h);
                self.key_to_sid.remove(&head_order.key);
                head_order.next
            };
            match new_head {
                None => {
                    self.head = None;
                    self.tail = None;
                }
                Some(n) => {
                    self.head = Some(n);
                    let new_order = &mut self.slab[n];
                    new_order.prev = None;
                }
            }
            Ok(())
        } else {
            Err(anyhow::anyhow!("List is empty"))
        }
    }

    pub fn remove_node(&mut self, key: K) -> bool {
        if let Some((_, sid)) = self.key_to_sid.remove_entry(&key) {
            let (prev, next) = {
                let order = self.slab.remove(sid);
                (order.prev, order.next)
            };
            if let Some(p) = prev {
                let prev_order = &mut self.slab[p];
                prev_order.next = next;
            } else {
                self.head = next;
            }
            if let Some(n) = next {
                let next_order = &mut self.slab[n];
                next_order.prev = prev;
            } else {
                self.tail = prev;
            }
            true
        } else {
            false
        }
    }

    pub fn node_value_mut(&mut self, key: &K) -> Option<&mut T> {
        if let Some(sid) = self.key_to_sid.get(key) {
            Some(&mut self.slab[*sid].value)
        } else {
            None
        }
    }

    pub fn to_vec(&self) -> Vec<&T> {
        let mut res = Vec::new();
        let mut cur = self.head;
        while let Some(c) = cur {
            let node = &self.slab[c];
            res.push(&node.value);
            cur = node.next;
        }
        res
    }

    pub fn fold<F, Acc>(&self, mut init: Acc, f: F) -> Acc
    where
        F: Fn(&mut Acc, &T),
    {
        let mut cur = self.head;
        while let Some(c) = cur {
            let node = &self.slab[c];
            f(&mut init, &node.value);
            cur = node.next;
        }
        init
    }

    pub fn iter(&self) -> LinkedListIter<'_, K, T> {
        LinkedListIter { list: self, current: self.head }
    }
}

impl<K: Clone + Eq + Hash, T: Clone + fmt::Debug> fmt::Debug for LinkedList<K, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

pub struct LinkedListIter<'a, K, T> {
    list: &'a LinkedList<K, T>,
    current: Option<usize>,
}

impl<'a, K: Clone + Eq + Hash, T: Clone> Iterator for LinkedListIter<'a, K, T> {
    type Item = &'a T;

    fn next(&mut self) -> Option<Self::Item> {
        self.current.map(|c| {
            let node = &self.list.slab[c];
            self.current = node.next;
            &node.value
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.list.len();
        (len, Some(len))
    }
}

impl<K: Clone + Eq + Hash, T: Clone> ExactSizeIterator for LinkedListIter<'_, K, T> {}

#[cfg(test)]
mod tests {
    use super::*;
    use itertools::Itertools;
    use std::collections::VecDeque;

    #[must_use]
    fn to_rev_vec<K: Clone + Eq + Hash, T: Clone>(list: &LinkedList<K, T>) -> Vec<&T> {
        let mut res = Vec::new();
        let mut cur = list.tail;
        while let Some(c) = cur {
            let node = &list.slab[c];
            res.push(&node.value);
            cur = node.prev;
        }
        res
    }

    #[test]
    fn simple_linked_list_test() -> Result<()> {
        let mut deque = (0..11).collect::<VecDeque<_>>();
        let mut keys = Vec::new();
        let mut list = LinkedList::new();
        for &elt in &deque {
            keys.push(elt);
            list.push_back(elt, elt);
        }

        assert_vec_deque_list_eq(&deque, &list);

        list.remove_front()?;
        deque.pop_front();

        assert_vec_deque_list_eq(&deque, &list);

        list.remove_front()?;
        deque.pop_front();

        assert_vec_deque_list_eq(&deque, &list);

        list.remove_node(keys[4]);
        deque.remove(2);

        assert_vec_deque_list_eq(&deque, &list);

        for _ in 0..5 {
            list.remove_front()?;
            deque.pop_front();
            assert_vec_deque_list_eq(&deque, &list);
        }

        for k in keys.iter().skip(8) {
            list.remove_node(*k);
            deque.pop_front();
            assert_vec_deque_list_eq(&deque, &list);
        }

        assert!(list.is_empty());
        Ok(())
    }

    fn assert_vec_deque_list_eq<
        K: Clone + Eq + Hash,
        T: std::fmt::Debug + Clone + Eq + PartialEq,
    >(
        deque: &VecDeque<T>,
        list: &LinkedList<K, T>,
    ) {
        let evec = deque.iter().cloned().collect_vec();
        for (a, b) in list.to_vec().iter().zip(evec.iter()) {
            assert_eq!(**a, *b);
        }
        let mut rev = evec;
        rev.reverse();
        for (a, b) in to_rev_vec(list).iter().zip(rev.iter()) {
            assert_eq!(**a, *b);
        }
    }

    #[test]
    fn test_len_and_is_empty() {
        let mut list: LinkedList<i32, i32> = LinkedList::new();
        assert!(list.is_empty());
        assert_eq!(list.len(), 0);

        list.push_back(1, 10);
        assert!(!list.is_empty());
        assert_eq!(list.len(), 1);

        list.push_back(2, 20);
        list.push_back(3, 30);
        assert_eq!(list.len(), 3);

        list.remove_node(2);
        assert_eq!(list.len(), 2);

        list.clear();
        assert!(list.is_empty());
        assert_eq!(list.len(), 0);
    }

    #[test]
    fn test_contains_key_and_get() {
        let mut list: LinkedList<i32, &str> = LinkedList::new();

        assert!(!list.contains_key(&1));
        assert!(list.get(&1).is_none());

        list.push_back(1, "one");
        list.push_back(2, "two");
        list.push_back(3, "three");

        assert!(list.contains_key(&1));
        assert!(list.contains_key(&2));
        assert!(list.contains_key(&3));
        assert!(!list.contains_key(&4));

        assert_eq!(list.get(&1), Some(&"one"));
        assert_eq!(list.get(&2), Some(&"two"));
        assert_eq!(list.get(&3), Some(&"three"));
        assert_eq!(list.get(&4), None);

        list.remove_node(2);
        assert!(!list.contains_key(&2));
        assert!(list.get(&2).is_none());
    }

    #[test]
    fn test_front_and_back() {
        let mut list: LinkedList<i32, i32> = LinkedList::new();

        assert!(list.front().is_none());
        assert!(list.back().is_none());

        list.push_back(1, 10);
        assert_eq!(list.front(), Some(&10));
        assert_eq!(list.back(), Some(&10));

        list.push_back(2, 20);
        assert_eq!(list.front(), Some(&10));
        assert_eq!(list.back(), Some(&20));

        list.push_back(3, 30);
        assert_eq!(list.front(), Some(&10));
        assert_eq!(list.back(), Some(&30));

        let _unused = list.remove_front();
        assert_eq!(list.front(), Some(&20));
        assert_eq!(list.back(), Some(&30));
    }

    #[test]
    fn test_clear() {
        let mut list: LinkedList<i32, i32> = LinkedList::new();
        for i in 0..10 {
            list.push_back(i, i * 10);
        }
        assert_eq!(list.len(), 10);

        list.clear();

        assert!(list.is_empty());
        assert_eq!(list.len(), 0);
        assert!(list.front().is_none());
        assert!(list.back().is_none());
        assert!(!list.contains_key(&0));

        // can still add after clear
        list.push_back(100, 1000);
        assert_eq!(list.len(), 1);
        assert_eq!(list.front(), Some(&1000));
    }

    #[test]
    fn test_iter() {
        let mut list: LinkedList<i32, i32> = LinkedList::new();
        for i in 0..5 {
            list.push_back(i, i * 10);
        }

        // test iter values
        let collected: Vec<i32> = list.iter().cloned().collect();
        assert_eq!(collected, vec![0, 10, 20, 30, 40]);

        // test iter with to_vec equivalence
        let from_iter: Vec<&i32> = list.iter().collect();
        let from_to_vec = list.to_vec();
        assert_eq!(from_iter, from_to_vec);

        // test ExactSizeIterator
        let iter = list.iter();
        assert_eq!(iter.len(), 5);

        // test iter on empty list
        let empty_list: LinkedList<i32, i32> = LinkedList::new();
        assert_eq!(empty_list.iter().count(), 0);
    }
}
